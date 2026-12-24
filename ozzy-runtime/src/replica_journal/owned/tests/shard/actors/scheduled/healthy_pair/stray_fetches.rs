//! A leader gets history requests that it cannot answer: a peer still asks
//! for the log of an earlier incarnation, or read other limits from its
//! configuration. Each goes unanswered, and the leader goes on.

use super::super::super::super::proposal::request;
use super::super::history::fetch_message;
use super::retired_base::retired_cluster;
use super::*;
use ozzy_proto::RequestId;
use ozzy_replication::{Digest, JournalGeneration, LogSource, OpNumber, wire::FetchOps};

/// The requests of one peer for the leader's log, from right to wrong.
fn strays(right: FetchOps) -> [(&'static str, FetchOps); 6] {
    let other = Digest::from_bytes([77; 32]);
    let source = |change: fn(&mut LogSource)| {
        let mut request = right;
        change(&mut request.source);
        request
    };
    [
        (
            "an earlier incarnation",
            source(|source| source.generation = JournalGeneration(999)),
        ),
        (
            "another end",
            source(|source| source.accepted.digest = Digest::from_bytes([77; 32])),
        ),
        (
            "an end it does not hold yet",
            source(|source| source.accepted.op.0 += 1_000),
        ),
        (
            "another predecessor",
            FetchOps {
                predecessor: Prefix {
                    digest: other,
                    ..right.predecessor
                },
                ..right
            },
        ),
        (
            "more operations than it sends",
            FetchOps {
                max_operations: 1 << 20,
                ..right
            },
        ),
        (
            "less than one operation",
            FetchOps {
                max_body_bytes: 1,
                ..right
            },
        ),
    ]
}

/// The request for the last operation of `leader`'s log.
fn last_operation(cluster: &Cluster, leader: usize, before: Prefix) -> FetchOps {
    let status = cluster.status(leader);
    let normal = status.normal.unwrap();
    assert_eq!(normal.accepted.op, OpNumber(before.op.0 + 1));
    FetchOps {
        scope: status.scope,
        request_id: RequestId::from_bytes([93; 16]),
        source: LogSource {
            voter: node(leader),
            generation: normal.journal.generation,
            accepted: normal.accepted,
        },
        predecessor: before,
        max_operations: actor_config().transfer.max_operations as u32,
        max_body_bytes: actor_config().transfer.max_body_bytes as u32,
    }
}

/// Send `leader` the strays of `right`, then `right` itself, which alone is
/// answered.
fn answers_only(cluster: &mut Cluster, leader: usize, right: FetchOps) {
    for (case, stray) in strays(right) {
        cluster.fetch(leader, stray);
        assert_eq!(cluster.leader(), Some(leader), "{case}");
        assert_eq!(cluster.transport.served, 0, "{case}");
    }
    cluster.fetch(leader, right);
    assert_eq!(cluster.transport.served, 1);
}

impl Cluster {
    /// Give `leader` time for a request that actor 2 sent it.
    fn fetch(&mut self, leader: usize, request: FetchOps) {
        let now = self.now;
        self.normal(leader)
            .receive(&fetch_message(request), now)
            .unwrap();
        self.steps(200);
    }
}

#[test]
fn no_history_request_stops_a_leader_that_retired_its_election_history() {
    let mut cluster = retired_cluster();
    let before = cluster.status(0).normal.unwrap().accepted;
    let append = |cluster: &mut Cluster, sequence| {
        cluster.submit(0, "append", |buffer| {
            buffer.prepare_append(request(12, sequence, 1)).unwrap();
        });
    };
    append(&mut cluster, 1);
    let right = last_operation(&cluster, 0, before);
    cluster.wait_caught_up(1, "follower 1");
    cluster.wait_caught_up(2, "follower 2");
    answers_only(&mut cluster, 0, right);
    append(&mut cluster, 2);
    CLOCK.with(|clock| clock.set(123));
    cluster.close();
}

#[test]
fn no_history_request_stops_a_leader_that_keeps_its_election_history() {
    let mut cluster = Cluster::new();
    cluster.propose(0, 1, "first view");
    let before = cluster.status(0).normal.unwrap().accepted;
    cluster.propose(0, 2, "first view");
    cluster.wait_caught_up(1, "follower 1");
    cluster.wait_caught_up(2, "follower 2");
    cluster.cut(0);
    cluster.now += Duration::from_secs(3);
    assert!(cluster.run_until(|nodes| leader(nodes) == Some(1)));
    let right = last_operation(&cluster, 1, before);
    answers_only(&mut cluster, 1, right);
    cluster.propose(1, 3, "second view");
    cluster.close();
}
