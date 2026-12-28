//! A leader gets history requests that it cannot answer: a peer still asks
//! for a log that the group left, or takes less than one operation. Each goes
//! unanswered, and the leader goes on.

use super::super::super::super::proposal::request;
use super::super::history::fetch_message;
use super::retired_base::{create, retired_cluster};
use super::*;
use ozzy_proto::RequestId;
use ozzy_replication::{Digest, JournalGeneration, LogSource, OpNumber, wire::FetchOps};

/// Requests like `right` that the leader cannot answer.
fn strays(right: FetchOps) -> [(&'static str, FetchOps); 4] {
    let forked = |prefix: Prefix| Prefix {
        digest: Digest::from_bytes([77; 32]),
        ..prefix
    };
    let mut fork = right;
    fork.source.accepted = forked(right.source.accepted);
    let mut ahead = fork;
    ahead.source.accepted.op.0 += 1_000;
    let predecessor = FetchOps {
        predecessor: forked(right.predecessor),
        ..right
    };
    let small = FetchOps {
        max_body_bytes: 1,
        ..right
    };
    [
        ("another end", fork),
        ("an end past its log", ahead),
        ("another predecessor", predecessor),
        ("less than one operation", small),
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

/// Send `leader` the strays of `right`, then `right` itself, also as a peer
/// asks that knows the leader's incarnation before a clean stop, or that read
/// larger limits from its configuration. Only the last three are answered.
fn answers_only(cluster: &mut Cluster, leader: usize, right: FetchOps) {
    for (case, stray) in strays(right) {
        cluster.fetch(leader, stray);
        assert_eq!(cluster.leader(), Some(leader), "{case}");
        assert_eq!(cluster.transport.served, 0, "{case}");
    }
    let mut before = right;
    before.source.generation = JournalGeneration(999);
    let large = FetchOps {
        max_operations: 1 << 20,
        max_body_bytes: 1 << 30,
        ..right
    };
    for (sent, request) in [(1, right), (2, before), (3, large)] {
        cluster.fetch(leader, request);
        assert_eq!(cluster.transport.served, sent);
    }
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

/// Follower 2 asks for history of the leader from before a clean stop, again
/// and again. Each time the leader looks up where that log ends.
#[test]
fn a_peer_that_keeps_asking_holds_back_nothing_that_another_gets() {
    let mut cluster = Cluster::new();
    cluster.submit(0, "create", create);
    let before = cluster.status(0).normal.unwrap().accepted;
    cluster.append(0, 0);
    for follower in [1, 2] {
        cluster.wait_caught_up(follower, "both");
    }
    let mut request = last_operation(&cluster, 0, before);
    request.source.generation = JournalGeneration(999);
    cluster.cut(1);
    for sequence in 1..9 {
        cluster.append_large(0, sequence);
    }
    let had = cluster.status(1).normal.unwrap().accepted;
    let idle = cluster.normal(0).arenas();
    cluster.join(0, 1, LinkSessionId::from_bytes([80; 16]));
    let reads = cluster.run_until(|nodes| match &nodes[0] {
        Node::Normal(leader) => leader.arenas() < idle,
        Node::Recovering(_) => false,
    });
    assert!(reads, "the leader reads for follower 1");
    let got = (0..200).any(|_| {
        let now = cluster.now;
        let leader = cluster.normal(0);
        leader.receive(&fetch_message(request), now).unwrap();
        cluster.steps(1);
        cluster.status(1).normal.unwrap().accepted.op > had.op
    });
    assert!(got, "{:#?}", cluster.statuses());
    cluster.wait_caught_up(1, "follower 1");
    cluster.close();
}
