//! `CreatePartitions` through the listener, in front of brokers with an admin
//! endpoint. Gateways that already serve the topic use what it got.

use super::topics::{administered, append, append_retried, beside, leader};
use super::*;
use crate::routes::Routes;

/// A topic and how many partitions it is to have.
type Asked<'a> = (&'a str, i32);

impl Client {
    /// Give topics more partitions; the code of each.
    pub(super) async fn grow(
        &mut self,
        version: i16,
        asked: &[Asked<'_>],
        validate_only: bool,
    ) -> Vec<i16> {
        let flexible = Api::CreatePartitions.flexible(version);
        let request = request_of(Api::CreatePartitions, version, 78, |writer| {
            writer.count(Some(asked.len()), flexible);
            for (name, partitions) in asked {
                writer.string(name, flexible);
                writer.i32(*partitions);
                writer.count(None, flexible);
                writer.tags(flexible);
            }
            writer.i32(30_000);
            writer.bool(validate_only);
            writer.tags(flexible);
        });
        self.send(&request).await;
        let (echoed, bytes) = self.answer().await;
        assert_eq!(echoed, 78);
        let mut reader = Reader::new(&bytes);
        reader.tags(flexible).unwrap();
        assert_eq!(reader.i32().unwrap(), 0);
        let count = reader.count(flexible, 1).unwrap().unwrap();
        assert_eq!(count, asked.len());
        let codes = asked.iter().map(|(name, _)| {
            assert_eq!(reader.string(flexible).unwrap(), *name);
            let code = reader.i16().unwrap();
            let message = reader.nullable_string(flexible).unwrap();
            assert_eq!(message.is_some(), code != error::NONE, "{message:?}");
            reader.tags(flexible).unwrap();
            code
        });
        let codes = codes.collect();
        reader.tags(flexible).unwrap();
        assert_eq!(reader.remaining(), 0);
        codes
    }

    /// Ask for topic `name` until it has `count` partitions with a leader.
    async fn until_partitions(&mut self, name: &str, count: usize) {
        loop {
            let read = self.metadata(9, Some(&[name])).await;
            let partitions = &read.topics[0].partitions;
            if partitions.len() == count && partitions.iter().all(|one| one.leader >= 0) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

async fn growing(mode: DeploymentMode) {
    let brokers = administered(mode, None).await;
    serving_on(brokers, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let replicas = sentinel::NO_REPLICATION;
        client
            .create(7, &[("events", 1, replicas, &[])], false)
            .await;
        let last = fixture.brokers.brokers.len() - 1;
        beside(fixture, last, async |address| {
            // The other gateway caches the topic.
            let mut other = Client::connect(address).await;
            other.until_partitions("events", 1).await;

            let refused = [
                (TOPIC, 100),
                ("nothing", 2),
                ("events", 1),
                ("events", 1),
                ("hidden", 2),
            ];
            let expected = [
                error::POLICY_VIOLATION,
                error::UNKNOWN_TOPIC_OR_PARTITION,
                error::INVALID_REQUEST,
                error::INVALID_REQUEST,
                error::POLICY_VIOLATION,
            ];
            assert_eq!(client.grow(0, &refused, false).await, expected);
            let same = client.grow(1, &[("events", 1)], false).await;
            assert_eq!(same, [error::INVALID_PARTITIONS]);
            for validate_only in [true, false] {
                let beyond = client.grow(1, &[("events", 1025)], validate_only).await;
                assert_eq!(beyond, [error::INVALID_PARTITIONS]);
            }
            let many = client.grow(2, &[("events", 7)], false).await;
            assert_eq!(many, [error::POLICY_VIOLATION]);
            assert_eq!(client.grow(3, &[("events", 6)], true).await, [error::NONE]);
            let read = client.metadata(9, Some(&["events"])).await;
            assert_eq!(read.topics[0].partitions.len(), 1, "it was to check only");

            for (version, partitions) in (0..=3).zip(3..=6) {
                let asked = [("events", partitions)];
                let grown = client.grow(version, &asked, false).await;
                assert_eq!(grown, [error::NONE], "version {version}");
            }
            client.until_partitions("events", 6).await;
            other.until_partitions("events", 6).await;
        })
        .await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_topic_gets_more_partitions_on_a_single_broker() {
    growing(DeploymentMode::Single).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_topic_gets_more_partitions_on_three_brokers() {
    growing(DeploymentMode::Three).await;
}

/// A gateway keeps the writer of a topic open. It writes to the partitions the
/// topic gets, after errors that a Kafka client retries on.
#[tokio::test(flavor = "current_thread")]
async fn an_open_writer_takes_batches_for_added_partitions() {
    let brokers = administered(DeploymentMode::Single, None).await;
    serving_on(brokers, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let replicas = sentinel::NO_REPLICATION;
        client
            .create(7, &[("events", 1, replicas, &[])], false)
            .await;
        assert_eq!(leader(&mut client, "events", 0).await, 0);
        assert_eq!(append_retried(&mut client, "events", 0).await, 0);
        assert_eq!(client.grow(3, &[("events", 6)], false).await, [error::NONE]);
        for index in 1..6 {
            assert_eq!(append_retried(&mut client, "events", index).await, 0);
        }
        let (code, offset) = append(&mut client, "events", 0).await;
        assert_eq!(code, error::NONE);
        assert!(offset > 0, "the writer before went on");
        let beyond = append(&mut client, "events", 6).await;
        assert_eq!(beyond.0, error::UNKNOWN_TOPIC_OR_PARTITION);
        let end = crate::fetch::Asked {
            index: 5,
            timestamp: sentinel::LATEST_TIMESTAMP,
        };
        let asked = [("events", vec![end])];
        let listed = fixture.cluster.list_offsets(&asked, &Rights::Trusted).await;
        assert_eq!(listed[0].1[0].offset, offset, "one batch each");
    })
    .await;
}

/// A topic that another gateway deleted still holds room for its routes here,
/// which the partitions that a topic gets need.
#[tokio::test(flavor = "current_thread")]
async fn a_topic_that_gets_partitions_takes_the_room_of_a_deleted_one() {
    let brokers = administered(DeploymentMode::Single, None).await;
    serving_on(brokers, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        beside(fixture, 0, async |address| {
            // It routes 8 partitions at once.
            let mut other = Client::connect(address).await;
            let replicas = sentinel::NO_REPLICATION;
            for (name, partitions) in [("audit", 3), ("events", 1)] {
                client
                    .create(7, &[(name, partitions, replicas, &[])], false)
                    .await;
                assert_eq!(append_retried(&mut other, name, 0).await, 0);
            }
            let gone = client.delete(6, &[(Some("audit"), [0; 16])]).await;
            assert_eq!(gone[0].2, error::NONE);
            assert_eq!(client.grow(3, &[("events", 6)], false).await, [error::NONE]);
            for index in 1..6 {
                assert_eq!(append_retried(&mut other, "events", index).await, 0);
            }
        })
        .await;
    })
    .await;
}

/// Nothing tells a gateway that another one has a topic grow.
#[tokio::test(flavor = "current_thread")]
async fn a_partition_that_a_topic_just_got_is_found_at_once() {
    let brokers = administered(DeploymentMode::Single, None).await;
    serving_on(brokers, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let (links, cluster, _listener) = gateway(&fixture.brokers, 0).await;
        let routes = Routes::new(links.clone(), 4);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let number = async |index| {
            let found = routes.partition("events", index, deadline).await;
            found.map(|(_, number)| number)
        };
        let created = [("events", 1, sentinel::NO_REPLICATION, &[][..])];
        client.create(7, &created, false).await;
        assert_eq!(number(0).await, Ok(0));
        assert_eq!(client.grow(3, &[("events", 2)], false).await, [error::NONE]);
        assert_eq!(number(1).await, Ok(1));
        for unknown in [2, -1] {
            let refused = Err(error::UNKNOWN_TOPIC_OR_PARTITION);
            assert_eq!(number(unknown).await, refused);
        }
        drop(cluster);
        links.shutdown().await.unwrap();
    })
    .await;
}

/// The threads of a gateway share its links and the room for routes in them,
/// but not what they looked up.
#[tokio::test(flavor = "current_thread")]
async fn a_thread_frees_the_room_of_a_deleted_topic_that_another_looked_up() {
    let brokers = administered(DeploymentMode::Single, None).await;
    serving_on(brokers, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        // It routes 8 partitions at once.
        let (links, cluster, _listener) = gateway(&fixture.brokers, 0).await;
        let [first, second] = [(); 2].map(|()| Routes::new(links.clone(), 4));
        let replicas = sentinel::NO_REPLICATION;
        client
            .create(7, &[("audit", 5, replicas, &[])], false)
            .await;
        first.get("audit").await.unwrap();
        let gone = client.delete(6, &[(Some("audit"), [0; 16])]).await;
        assert_eq!(gone[0].2, error::NONE);
        client
            .create(7, &[("events", 6, replicas, &[])], false)
            .await;
        let routes = second.get("events").await.unwrap();
        assert_eq!(routes.metadata().partition_count(), 6);
        // The first had it cached.
        let gone = first.get("audit").await.map(|_| ());
        assert_eq!(gone, Err(error::UNKNOWN_TOPIC_OR_PARTITION));
        drop((cluster, routes));
        links.shutdown().await.unwrap();
    })
    .await;
}
