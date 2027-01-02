//! The three-voter group that the tests share, and the timing of its drivers.

use std::time::Duration;

use ozzy_journal::operation::{
    Barrier, CanonicalOperation, OperationBody, OperationKind, OperationLimits,
    canonical_body_digest, encode_operation_body,
};
use ozzy_proto::{GroupId, LinkSessionId, NodeId, OperationId};
use ozzy_replication::driver::{ReplicaDriver, Timing};
use ozzy_replication::flow::ReceiveEpoch;
use ozzy_replication::{
    Configuration, Digest, JournalGeneration, NormalReplica, PipelineLimits, Prefix,
    PreparedOperation, Scope,
};

pub(crate) const LIMITS: PipelineLimits = PipelineLimits {
    max_operations: 8,
    max_body_bytes: 1024,
};

pub(crate) fn node(index: u8) -> NodeId {
    NodeId::from_bytes([index + 1; 16])
}

pub(crate) fn configuration() -> Configuration {
    Configuration::new(
        GroupId::from_bytes([7; 16]),
        1,
        Digest::from_bytes([8; 32]),
        [node(0), node(1), node(2)],
    )
    .unwrap()
}

pub(crate) fn session() -> LinkSessionId {
    LinkSessionId::from_bytes([9; 16])
}

pub(crate) fn epoch() -> ReceiveEpoch {
    ReceiveEpoch::new(20).unwrap()
}

/// The encoded body of a barrier with this ID.
pub(crate) fn barrier_body(id: u8) -> Vec<u8> {
    let body = OperationBody::Barrier(Barrier {
        operation_id: OperationId::from_bytes([id; 16]),
    });
    encode_operation_body(&body, OperationLimits::default()).unwrap()
}

/// The operation after `previous`, as the primary of `scope` admits it: a
/// barrier with this ID.
pub(crate) fn barrier(scope: Scope, previous: Prefix, id: u8) -> PreparedOperation {
    let body = barrier_body(id);
    PreparedOperation::from_verified(
        &CanonicalOperation {
            group_id: scope.group_id,
            configuration_epoch: scope.configuration_epoch,
            original_view: scope.view,
            op_number: previous.op.0 + 1,
            previous_digest: previous.digest,
            kind: OperationKind::Barrier,
            body: &body,
        },
        canonical_body_digest(&body),
    )
}

/// Voter `index` with an empty log and this much room in its pipeline.
pub(crate) fn replica(index: u8, max_operations: usize, max_body_bytes: usize) -> NormalReplica {
    NormalReplica::bootstrap(
        configuration(),
        node(index),
        JournalGeneration(u128::from(index) + 1),
        PipelineLimits {
            max_operations,
            max_body_bytes,
        },
    )
    .unwrap()
}

pub(crate) fn normal(index: u8) -> NormalReplica {
    replica(index, LIMITS.max_operations, LIMITS.max_body_bytes)
}

pub(crate) fn timing() -> Timing {
    Timing {
        heartbeat: Duration::from_millis(10),
        primary_timeout: Duration::from_millis(100),
        slow_timeout: Duration::from_millis(100),
        retransmit: Duration::from_millis(10),
        election_timeout: Duration::from_millis(200),
        max_election_timeout: Duration::from_secs(2),
    }
}

pub(crate) fn driver(normal: NormalReplica) -> ReplicaDriver {
    ReplicaDriver::from_normal(normal, Duration::ZERO, timing()).unwrap()
}
