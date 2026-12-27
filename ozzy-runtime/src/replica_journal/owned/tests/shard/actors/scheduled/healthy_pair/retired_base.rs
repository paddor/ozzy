//! A long-lived flow channel's base falls out of retained history. A follower
//! that then reports a receipt older than the flow history must not stop the
//! leader, which verifies that receipt from the journal.

use super::super::super::super::proposal::request;
use super::*;
use ozzy_journal::operation::{
    CreatePartition, OpenProducer, OperationBody, OperationLimits, RetentionPolicy,
    encode_operation_body,
};
use ozzy_proto::{
    OperationId, OwnerEpoch, PartitionId, PartitionIncarnation, ProducerEpoch, ProducerId,
};

fn partition() -> PartitionIncarnation {
    PartitionIncarnation::from_bytes([11; 16])
}

fn push(buffer: &mut ProposalBuffer, body: &OperationBody<'_>) {
    buffer
        .push(
            body.kind(),
            &encode_operation_body(body, OperationLimits::default()).unwrap(),
        )
        .unwrap();
}

pub(in super::super) fn create(buffer: &mut ProposalBuffer) {
    push(
        buffer,
        &OperationBody::CreatePartition(CreatePartition {
            partition: partition(),
            stream: "stream",
            topic: "orders",
            partition_id: PartitionId::ZERO,
            owner_epoch: OwnerEpoch::INITIAL,
            policy_revision: None,
            delay_max_millis: None,
            dedup_window_millis: None,
            retention: RetentionPolicy {
                max_age_millis: std::num::NonZeroU64::new(1_000),
                max_bytes: None,
            },
        }),
    );
    open_producer(buffer, 12);
}

pub(super) fn open_producer(buffer: &mut ProposalBuffer, id: u8) {
    push(
        buffer,
        &OperationBody::OpenProducer(OpenProducer {
            partition: partition(),
            producer_id: ProducerId::from_bytes([id; 16]),
            expected_epoch: None,
            new_epoch: ProducerEpoch::INITIAL,
            operation_id: OperationId::from_bytes([id + 1; 16]),
        }),
    );
}

/// The first segment that broker `broker` still has.
pub(super) fn oldest_segment(cluster: &Cluster, broker: usize) -> Option<u64> {
    segments(cluster, broker).next()
}

/// The numbers of all segment files that `broker` has.
pub(super) fn segments(cluster: &Cluster, broker: usize) -> impl Iterator<Item = u64> + '_ {
    let image = cluster.controller.image();
    (0..64).filter(move |id| {
        let path = format!("/g0-b{broker}/segments/{id}.log");
        image.exists(std::path::Path::new(&path), false)
    })
}

/// Three brokers whose leader retired its first segment, and with it the
/// history before the topic's first records.
pub(super) fn retired_cluster() -> Cluster {
    CLOCK.with(|clock| clock.set(1_000));
    let mut cluster = Cluster::new();
    cluster.submit(0, "create", create);
    cluster.submit(0, "record", |buffer| {
        buffer.prepare_append(request(12, 0, 1)).unwrap();
    });
    // The channel base goes with the segment.
    cluster.retire(0);
    cluster
}

impl Cluster {
    /// Let the first segment of `leader` age, until retention rolls and
    /// retires it.
    pub(super) fn retire(&mut self, leader: usize) {
        let first = oldest_segment(self, leader).unwrap();
        CLOCK.with(|clock| clock.set(5_000));
        for _ in 0..100_000 {
            self.steps(1);
            if oldest_segment(self, leader).is_some_and(|oldest| oldest > first) {
                return;
            }
        }
        panic!("the first segment stayed: {:#?}", self.statuses());
    }
}

#[test]
fn a_receipt_older_than_flow_history_does_not_stop_the_leader_after_retirement() {
    let mut cluster = retired_cluster();

    // Publications to follower 1 wait until the leader has moved on far past
    // its flow history. The follower then reads a few and loses the rest. Its
    // receipt is older than that history but newer than the leader last
    // counted as sent, and only repair can move it.
    cluster.transport.held = vec![1];
    for sequence in 1..=64 {
        cluster.submit(0, "behind", |buffer| {
            buffer.prepare_append(request(12, sequence, 1)).unwrap();
        });
    }
    let counted = cluster.status(1).normal.unwrap().accepted.op.0 + 8;
    cluster.transport.held.clear();
    assert!(cluster.run_until(|nodes| {
        nodes[1]
            .status()
            .normal
            .is_some_and(|normal| normal.accepted.op.0 > counted)
    }));
    cluster.transport.lanes[1].clear();
    cluster.submit(0, "after", |buffer| {
        buffer.prepare_append(request(12, 65, 1)).unwrap();
    });
    cluster.wait_caught_up(1, "follower 1");
    CLOCK.with(|clock| clock.set(123));
    cluster.close();
}

/// A leader that restarts knows none of its channels, and can no longer check
/// where they began. Its followers have all that it retired, so they begin new
/// ones, and get what they missed.
#[test]
fn a_leader_that_restarts_after_retirement_repairs_its_followers() {
    let mut cluster = retired_cluster();
    for follower in [1, 2] {
        cluster.wait_caught_up(follower, "before the restart");
    }
    cluster.reopen(0, LinkSessionId::from_bytes([80; 16]), |stop| {
        Some(stop.expect("a leader whose log is durable stops cleanly"))
    });
    assert!(cluster.run_until(|nodes| leader(nodes) == Some(0)));
    cluster.transport.slow = vec![1, 2];
    cluster.transport.lost = true;
    let mut missed = Box::pin(cluster.send(0, 1));
    cluster.steps(200);
    cluster.transport.slow.clear();
    assert!(cluster.run_until(|_| poll(missed.as_mut()).is_ready()));
    for follower in [1, 2] {
        cluster.wait_caught_up(follower, "after the restart");
        assert_eq!(cluster.status(follower).scope.view, 0);
    }
    CLOCK.with(|clock| clock.set(123));
    cluster.close();
}
