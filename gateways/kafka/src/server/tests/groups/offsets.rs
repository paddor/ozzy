//! Committed offsets and admin views through the listener, kept in the
//! groups topic across gateway restarts and takeovers.

use super::*;
use crate::offsets::tests::{commit_request, fetch_request};
use crate::offsets::{Commit, CommitPartition, FetchGroup};
use std::cell::Cell;

/// A commit of `offset` for partitions 0 and 1 of the orders topic.
pub(in crate::server::tests) fn commit_of<'a>(
    group: &'a str,
    generation: i32,
    member: &'a str,
    offset: i64,
) -> Commit<'a> {
    let partition = |partition| CommitPartition {
        partition,
        offset,
        epoch: sentinel::NO_EPOCH,
        metadata: Some("note"),
    };
    Commit {
        group,
        generation,
        member,
        instance: None,
        topics: vec![(TOPIC, vec![partition(0), partition(1)])],
    }
}

impl Client {
    /// The codes of one `OffsetCommit` v8.
    async fn commit_once(&mut self, commit: &Commit<'_>) -> Vec<i16> {
        let answer = self
            .call(Api::OffsetCommit, 9, &commit_request(9, commit))
            .await;
        let mut reader = Reader::new(&answer);
        assert_eq!(reader.i32(), Ok(0));
        let mut codes = Vec::new();
        for _ in 0..reader.count(true, 1).unwrap().unwrap() {
            reader.string(true).unwrap();
            for _ in 0..reader.count(true, 1).unwrap().unwrap() {
                reader.i32().unwrap();
                codes.push(reader.i16().unwrap());
                reader.tags(true).unwrap();
            }
            reader.tags(true).unwrap();
        }
        codes
    }

    /// The codes of an `OffsetCommit` v8, sent again while the coordinator
    /// loads or is not known.
    pub(in crate::server::tests) async fn commit(&mut self, commit: &Commit<'_>) -> Vec<i16> {
        loop {
            let codes = self.commit_once(commit).await;
            let retried = [
                error::COORDINATOR_LOAD_IN_PROGRESS,
                error::COORDINATOR_NOT_AVAILABLE,
            ];
            if !codes.iter().all(|code| retried.contains(code)) {
                return codes;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// The group code and `(partition, offset, metadata)` of an
    /// `OffsetFetch` v8 for partitions 0 and 1 of the orders topic, asked
    /// again while the coordinator loads or is not known.
    pub(in crate::server::tests) async fn offsets(
        &mut self,
        group: &str,
    ) -> (i16, Vec<(i32, i64, String)>) {
        let asked = [FetchGroup {
            group,
            topics: Some(vec![(TOPIC, vec![0, 1])]),
        }];
        loop {
            let answer = self
                .call(Api::OffsetFetch, 9, &fetch_request(9, &asked))
                .await;
            let mut reader = Reader::new(&answer);
            assert_eq!(reader.i32(), Ok(0));
            assert_eq!(reader.count(true, 1), Ok(Some(1)));
            assert_eq!(reader.string(true), Ok(group));
            let mut partitions = Vec::new();
            for _ in 0..reader.count(true, 1).unwrap().unwrap() {
                assert_eq!(reader.string(true), Ok(TOPIC));
                for _ in 0..reader.count(true, 1).unwrap().unwrap() {
                    let partition = reader.i32().unwrap();
                    let offset = reader.i64().unwrap();
                    reader.i32().unwrap();
                    let metadata = reader.nullable_string(true).unwrap().unwrap().to_owned();
                    // A group's error goes into each partition too.
                    reader.i16().unwrap();
                    reader.tags(true).unwrap();
                    partitions.push((partition, offset, metadata));
                }
                reader.tags(true).unwrap();
            }
            let error = reader.i16().unwrap();
            if !matches!(
                error,
                error::COORDINATOR_LOAD_IN_PROGRESS | error::COORDINATOR_NOT_AVAILABLE
            ) {
                return (error, partitions);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// The `(group, state)` pairs of a `ListGroups` v5.
    pub(in crate::server::tests) async fn list_groups(&mut self) -> (i16, Vec<(String, String)>) {
        let mut body = Vec::new();
        let mut writer = crate::wire::Writer::new(&mut body);
        writer.count(Some(0), true);
        writer.count(Some(0), true);
        writer.tags(true);
        // Clients ask again while a partition of the groups topic still loads.
        let answer = loop {
            let answer = self.call(Api::ListGroups, 5, &body).await;
            let mut reader = Reader::new(&answer);
            assert_eq!(reader.i32(), Ok(0));
            if reader.i16() != Ok(error::COORDINATOR_LOAD_IN_PROGRESS) {
                break answer;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let mut reader = Reader::new(&answer);
        assert_eq!(reader.i32(), Ok(0));
        let error = reader.i16().unwrap();
        let mut groups = Vec::new();
        for _ in 0..reader.count(true, 1).unwrap().unwrap() {
            let group = reader.string(true).unwrap().to_owned();
            reader.string(true).unwrap();
            let state = reader.string(true).unwrap().to_owned();
            assert_eq!(reader.string(true), Ok("classic"));
            reader.tags(true).unwrap();
            groups.push((group, state));
        }
        groups.sort();
        (error, groups)
    }

    /// The state and member IDs of one group, from a `DescribeGroups` v5.
    async fn describe(&mut self, group: &str) -> (String, Vec<String>) {
        let mut body = Vec::new();
        let mut writer = crate::wire::Writer::new(&mut body);
        writer.count(Some(1), true);
        writer.string(group, true);
        writer.bool(false);
        writer.tags(true);
        let answer = self.call(Api::DescribeGroups, 5, &body).await;
        let mut reader = Reader::new(&answer);
        assert_eq!(reader.i32(), Ok(0));
        assert_eq!(reader.count(true, 1), Ok(Some(1)));
        assert_eq!(reader.i16(), Ok(error::NONE));
        assert_eq!(reader.string(true), Ok(group));
        let state = reader.string(true).unwrap().to_owned();
        reader.string(true).unwrap();
        reader.string(true).unwrap();
        let mut members = Vec::new();
        for _ in 0..reader.count(true, 1).unwrap().unwrap() {
            members.push(reader.string(true).unwrap().to_owned());
            for _ in 0..3 {
                reader.nullable_string(true).unwrap();
            }
            reader.nullable_bytes(true).unwrap();
            reader.nullable_bytes(true).unwrap();
            reader.tags(true).unwrap();
        }
        (state, members)
    }
}

#[tokio::test(flavor = "current_thread")]
async fn offsets_are_committed_fetched_and_kept_across_a_gateway_restart() {
    let (fixture, listener) = fixture(with_groups_topic(DeploymentMode::Single).await).await;
    let mut kept = None;
    with_groups(&fixture, listener, async |address, _| {
        let mut client = Client::connect(address).await;
        let simple = client
            .commit(&commit_of("audit", sentinel::NO_GENERATION, "", 40))
            .await;
        assert_eq!(simple, [error::NONE; 2]);
        let joined = client.join_new("orders-app").await;
        let synced = client.sync(&sync_of("orders-app", &joined, b"p0")).await;
        assert_eq!(synced.0, error::NONE);
        let member = commit_of("orders-app", 1, &joined.member, 7);
        assert_eq!(client.commit(&member).await, [error::NONE; 2]);
        let stale = commit_of("orders-app", 2, &joined.member, 8);
        assert_eq!(client.commit(&stale).await, [error::ILLEGAL_GENERATION; 2]);
        let read = client.offsets("orders-app").await;
        let note = || "note".to_owned();
        assert_eq!(read, (0, vec![(0, 7, note()), (1, 7, note())]));
        let (error, listed) = client.list_groups().await;
        assert_eq!(error, error::NONE);
        let pair = |group: &str, state: &str| (group.to_owned(), state.to_owned());
        assert_eq!(
            listed,
            [pair("audit", "Empty"), pair("orders-app", "Stable")]
        );
        let described = client.describe("orders-app").await;
        assert_eq!(
            described,
            ("Stable".to_owned(), vec![joined.member.clone()])
        );
        let unknown = client.offsets("nobody").await;
        assert_eq!(
            unknown,
            (
                error::NONE,
                vec![
                    (0, sentinel::NO_OFFSET, String::new()),
                    (1, sentinel::NO_OFFSET, String::new())
                ]
            )
        );
        kept = Some(joined);
    })
    .await;
    let joined = kept.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    with_groups(&fixture, listener, async |address, _| {
        let mut client = Client::connect(address).await;
        let read = client.offsets("orders-app").await;
        assert_eq!(read.1.iter().map(|p| p.1).collect::<Vec<_>>(), [7, 7]);
        assert_eq!(client.offsets("audit").await.1[1].1, 40);
        let member = commit_of("orders-app", 1, &joined.member, 9);
        assert_eq!(client.commit(&member).await, [error::NONE; 2]);
        assert_eq!(client.offsets("orders-app").await.1[0].1, 9);
    })
    .await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn every_worker_of_a_gateway_reaches_its_one_coordinator() {
    let (fixture, listener) = fixture(with_groups_topic(DeploymentMode::Single).await).await;
    let (links, cluster, other) = gateway(&fixture.brokers, 0).await;
    let groups = Groups::new(fixture.links.clone(), fixture.brokers.node(0), keeping());
    let addresses = [listener.local_addr().unwrap(), other.local_addr().unwrap()];
    let workers = vec![(listener, &fixture.cluster), (other, &cluster)];
    let test = async {
        let mut first = Client::connect(addresses[0]).await;
        let mut second = Client::connect(addresses[1]).await;
        let joined = first.join_new("orders-app").await;
        let synced = first.sync(&sync_of("orders-app", &joined, b"p0")).await;
        assert_eq!(synced.0, error::NONE);
        // The member joined through one worker. Through the other, its
        // heartbeat and its commit reach the same coordinator.
        let beat = second.heartbeat("orders-app", joined.generation, &joined.member);
        assert_eq!(beat.await, error::NONE);
        let member = commit_of("orders-app", joined.generation, &joined.member, 7);
        assert_eq!(second.commit(&member).await, [error::NONE; 2]);
        let note = || "note".to_owned();
        let read = first.offsets("orders-app").await;
        assert_eq!(read, (error::NONE, vec![(0, 7, note()), (1, 7, note())]));
    };
    let bounded = tokio::time::timeout(Duration::from_secs(60), test);
    tokio::select! {
        never = serve_grouped(&fixture, workers, &groups, OPEN, Limits::default()) => match never {},
        finished = bounded => finished.expect("the gateway made no bounded progress"),
    }
    drop(cluster);
    links.shutdown().await.unwrap();
    fixture.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn the_next_leader_s_gateway_serves_the_committed_offsets() {
    let (fixture, _listener) = fixture(with_groups_topic(DeploymentMode::Three).await).await;
    with_three(&fixture, async |addresses, groups| {
        // The lead can move before the commit is stored: a client then
        // commits at the next coordinator.
        let first = loop {
            let first = coordinating(&fixture, groups, "audit").await;
            let mut client = Client::connect(addresses[first]).await;
            let commit = commit_of("audit", sentinel::NO_GENERATION, "", 12);
            let codes = client.commit(&commit).await;
            if codes != [error::NOT_COORDINATOR; 2] {
                assert_eq!(codes, [error::NONE; 2]);
                break first;
            }
        };
        fixture.brokers.isolate(first, true);
        let next = (addresses, groups);
        let read = from_next(&fixture, next, ("audit", first), async |moved, _| {
            let (error, read) = moved.offsets("audit").await;
            if error == error::NOT_COORDINATOR {
                return None;
            }
            assert_eq!(error, error::NONE);
            Some(read)
        });
        let read = read.await;
        assert_eq!(read.iter().map(|p| p.1).collect::<Vec<_>>(), [12, 12]);
        fixture.brokers.isolate(first, false);
    })
    .await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_commit_the_brokers_never_confirm_fails_after_the_store_wait() {
    let (fixture, _listener) = fixture(with_groups_topic(DeploymentMode::Three).await).await;
    // Shorter than the election that ends the coordinator's lead.
    let keeping = Keeping {
        store_wait: Duration::from_millis(300),
        ..keeping()
    };
    with_three_keeping(&fixture, &keeping, async |addresses, groups| {
        loop {
            let (group, joined, first) = led_group(&fixture, addresses, groups).await;
            let mut client = Client::connect(addresses[first]).await;
            // Alone, the leader cannot confirm the commit: no follower hears
            // it.
            fixture.brokers.isolate(first, true);
            let commit = commit_of(&group, joined.generation, &joined.member, 5);
            let asked = tokio::time::Instant::now();
            let codes = client.commit_once(&commit).await;
            let waited = asked.elapsed();
            fixture.brokers.isolate(first, false);
            // The lead moved before the wait was over: the next try counts.
            if codes == [error::NOT_COORDINATOR; 2] {
                continue;
            }
            assert_eq!(codes, [error::COORDINATOR_NOT_AVAILABLE; 2]);
            assert!(waited >= keeping.store_wait, "answered after {waited:?}");
            break;
        }
    })
    .await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_record_that_waits_to_be_sent_holds_up_no_other_group() {
    let (fixture, _listener) = fixture(with_groups_topic(DeploymentMode::Three).await).await;
    // One unconfirmed record fills the writer: the next one waits for room.
    let mut writer = keeping().writer;
    writer.pending_bytes = Some(1);
    let keeping = Keeping {
        writer,
        store_wait: Duration::from_secs(10),
        ..keeping()
    };
    with_three_keeping(&fixture, &keeping, async |addresses, groups| {
        // On a slow machine an election can move the lead at any time. Then
        // the try says nothing, and the next one takes groups of its own.
        for round in 0..20 {
            if joins_beside_a_waiting_record(&fixture, addresses, groups, round).await {
                return;
            }
        }
        panic!("no member joined while a record waited");
    })
    .await;
    fixture.shutdown().await;
}

/// Cut off the broker that leads two groups. While a commit of one waits for
/// room, a member joins the other. Whether that worked before the lead moved.
async fn joins_beside_a_waiting_record(
    fixture: &Fixture,
    addresses: &[SocketAddr],
    groups: &[Groups],
    round: usize,
) -> bool {
    let busy = format!("orders-{round}");
    let first = coordinating(fixture, groups, &busy).await;
    let mut other = None;
    for number in 0..64 {
        let name = format!("tasks-{round}-{number}");
        if coordinating(fixture, groups, &name).await == first {
            other = Some(name);
            break;
        }
    }
    let Some(other) = other else {
        return false;
    };
    let mut client = Client::connect(addresses[first]).await;
    let Some(joined) = client.join_led(&busy).await else {
        return false;
    };
    let synced = client.sync(&sync_of(&busy, &joined, b"p0")).await;
    if synced.0 != error::NONE {
        return false;
    }
    // Alone, the leader confirms nothing: the commit's second record waits
    // for room until the election ends the lead.
    fixture.brokers.isolate(first, true);
    let commit = commit_of(&busy, joined.generation, &joined.member, 5);
    let mut probe = Client::connect(addresses[first]).await;
    let waits = Cell::new(true);
    let committing = async {
        let codes = client.commit_once(&commit).await;
        waits.set(false);
        codes
    };
    let joining = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        probe.join_led(&other).await.is_some() && waits.get()
    };
    let (codes, joined) = tokio::join!(committing, joining);
    fixture.brokers.isolate(first, false);
    assert!(!codes.contains(&error::NONE), "{codes:?}");
    joined
}
