//! A group prepares against a copy of only what its operations read. Its
//! outcome must be that of its operations admitted one by one.

use super::*;
use ozzy_journal::operation::{
    AppendBatchSummary, AppendResults, OperationLimits, RetryFingerprint,
};
use ozzy_proto::append::{AppendDisposition, AppendOutcome};

/// Few enough that the busiest producer below holds its limit.
const LIMITS: fn() -> StateLimits = || StateLimits {
    max_retry_spans: 7,
    max_producer_retry_spans: 3,
    max_producers: 4,
    ..StateLimits::default()
};

fn writer(number: u8) -> ProducerId {
    ProducerId::from_bytes([0x60 + number; 16])
}

fn group() -> ConsumerGroupId {
    ConsumerGroupId::from_bytes([0x71; 16])
}

fn member() -> ConsumerMemberId {
    ConsumerMemberId::from_bytes([0x72; 16])
}

/// The next record of `producer`, as `state` would accept it.
fn next_append(state: &CanonicalState, producer: ProducerId) -> OperationBody<'static> {
    let partition = state.partition(partition()).unwrap();
    let OperationBody::Append(mut body) = append(partition.next_offset.get(), 1) else {
        unreachable!()
    };
    let batch = &mut body.batches[0];
    batch.producer_id = producer;
    let session = partition.producer(producer);
    batch.producer_epoch = session.map_or(ProducerEpoch::new(1), |live| live.producer_epoch);
    batch.first_sequence =
        session.map_or(ProducerSequence::ZERO, |live| live.next_producer_sequence);
    OperationBody::Append(body)
}

fn opened(state: &CanonicalState, producer: ProducerId) -> OperationBody<'static> {
    let live = state.partition(partition()).unwrap().producer(producer);
    OperationBody::OpenProducer(OpenProducer {
        partition: partition(),
        producer_id: producer,
        expected_epoch: live.map(|live| live.producer_epoch),
        new_epoch: ProducerEpoch::new(live.map_or(1, |live| live.producer_epoch.get() + 1)),
        operation_id: fresh(state),
    })
}

fn fresh(state: &CanonicalState) -> OperationId {
    let mut id = [0x90; 16];
    id[..8].copy_from_slice(&state.revision().to_be_bytes());
    OperationId::from_bytes(id)
}

fn owner_append(state: &CanonicalState) -> OperationBody<'static> {
    let OperationBody::Append(mut body) = next_append(state, writer(0)) else {
        unreachable!()
    };
    body.batches[0].producer_id = ProducerId::from_bytes([0; 16]);
    body.batches[0].producer_epoch = ProducerEpoch::new(0);
    body.batches[0].first_sequence = ProducerSequence::ZERO;
    OperationBody::Append(body)
}

fn retire(state: &CanonicalState, producer: ProducerId) -> OperationBody<'static> {
    let live = state.partition(partition()).unwrap().producer(producer);
    OperationBody::RetireProducer(RetireProducer {
        partition: partition(),
        producer_id: producer,
        producer_epoch: live.map_or(ProducerEpoch::new(1), |live| live.producer_epoch),
        next_sequence: live.map_or(ProducerSequence::ZERO, |live| live.next_producer_sequence),
    })
}

/// Give up every retry result of `producer`.
fn floor(state: &CanonicalState, producer: ProducerId) -> OperationBody<'static> {
    let live = state.partition(partition()).unwrap().producer(producer);
    OperationBody::ProducerResultFloor(ProducerResultFloor {
        partition: partition(),
        producer_id: producer,
        producer_epoch: live.map_or(ProducerEpoch::new(1), |live| live.producer_epoch),
        expected_floor: live.map_or(ProducerSequence::ZERO, |live| live.producer_result_floor),
        new_floor: live.map_or(ProducerSequence::ZERO, |live| live.next_producer_sequence),
        operation_id: fresh(state),
    })
}

fn trim(state: &CanonicalState) -> OperationBody<'static> {
    let live = state.partition(partition()).unwrap();
    OperationBody::Trim(Trim {
        partition: partition(),
        expected_floor: live.retained_from,
        new_floor: live.producer_result_offset_floor().unwrap(),
        expected_operation_floor: state.operation_floor(),
        new_operation_floor: state.operation_floor() + 1,
        operation_id: fresh(state),
    })
}

fn progress(state: &CanonicalState, owner: ProgressOwner) -> OperationBody<'static> {
    let assignment = state.assignment(group(), partition());
    let expected = state.progress(owner, partition());
    let next = expected.map_or(1, |offset| offset.get() + 1);
    OperationBody::Progress(Progress {
        partition: partition(),
        owner,
        assignment: matches!(owner, ProgressOwner::ConsumerGroup(_)).then(|| ProgressAssignment {
            epoch: assignment.map_or(1, |live| live.epoch),
            member: member(),
        }),
        expected_progress: expected,
        new_progress: Offset::new(next),
        operation_id: fresh(state),
    })
}

fn assign(state: &CanonicalState) -> OperationBody<'static> {
    let live = state.assignment(group(), partition());
    let epoch = live.map(|live| live.epoch);
    OperationBody::Assign(Assign {
        partition: partition(),
        consumer_group_id: group(),
        expected_assignment_epoch: epoch.unwrap_or(0),
        new_assignment_epoch: epoch.unwrap_or(0) + 1,
        plan_revision: live.map_or(1, |live| live.plan_revision + 1),
        new_member: Some(member()),
        reset: false,
        resume_cursor: state
            .progress(ProgressOwner::ConsumerGroup(group()), partition())
            .unwrap_or(Offset::ZERO),
        operation_id: fresh(state),
    })
}

type Build = fn(&CanonicalState) -> OperationBody<'static>;

const OPERATIONS: [Build; 15] = [
    |state| next_append(state, writer(0)),
    |state| next_append(state, writer(1)),
    |state| next_append(state, writer(2)),
    |state| next_append(state, writer(3)),
    owner_append,
    |state| opened(state, writer(0)),
    |state| opened(state, writer(3)),
    |state| retire(state, writer(0)),
    |state| retire(state, writer(1)),
    |state| floor(state, writer(0)),
    trim,
    |state| {
        progress(
            state,
            ProgressOwner::Subscription(SubscriptionId::from_bytes([0x73; 16])),
        )
    },
    |state| progress(state, ProgressOwner::ConsumerGroup(group())),
    assign,
    |state| {
        OperationBody::Barrier(Barrier {
            operation_id: fresh(state),
        })
    },
];

/// Three producers: one at its own limit, one with some history, one without.
fn base() -> CanonicalImages {
    let mut images = CanonicalImages::new(LIMITS(), 64, 32);
    let mut admit = |body: Build| {
        let body = body(images.speculative());
        let next = images.speculative().revision() + 1;
        images.admit(next, &body).unwrap();
    };
    admit(|_| create());
    admit(|state| opened(state, writer(0)));
    admit(|state| opened(state, writer(1)));
    admit(|state| opened(state, writer(2)));
    for _ in 0..4 {
        admit(|state| next_append(state, writer(0)));
        admit(owner_append);
    }
    admit(|state| next_append(state, writer(1)));
    admit(owner_append);
    admit(|state| next_append(state, writer(1)));
    images.commit_through(9).unwrap();
    images
}

fn spans(state: &CanonicalState, producer: ProducerId) -> usize {
    let partition = state.partition(partition()).unwrap();
    partition.producer(producer).unwrap().result_spans().len()
}

#[test]
fn a_group_ends_as_its_operations_would_one_by_one() {
    let base = base();
    assert_eq!(spans(base.speculative(), writer(0)), 3);
    let (mut accepted, mut refused) = (0, 0);
    for first in OPERATIONS {
        for second in OPERATIONS {
            for third in OPERATIONS {
                for stale in [false, true] {
                    let mut single = base.clone();
                    let mut bodies = Vec::new();
                    let mut result = Ok(());
                    for (at, build) in [first, second, third].into_iter().enumerate() {
                        // A last operation that ignores the ones before it.
                        let seen = if stale && at == 2 { &base } else { &single };
                        let body = build(seen.speculative());
                        let number = single.speculative().revision() + 1;
                        bodies.push((number, body));
                        result = single.admit(number, &bodies[at].1);
                        if result.is_err() {
                            break;
                        }
                    }
                    let mut grouped = base.clone();
                    let prepared = grouped.prepare_group(&bodies);
                    assert_eq!(grouped, base);
                    match result {
                        Ok(()) => {
                            grouped.install_prepared_group(prepared.unwrap()).unwrap();
                            assert_eq!(grouped, single, "{bodies:?}");
                            accepted += 1;
                        }
                        Err(error) => {
                            assert_eq!(prepared.err(), Some(error), "{bodies:?}");
                            refused += 1;
                        }
                    }
                }
            }
        }
    }
    assert!(accepted > 1_000 && refused > 1_000, "{accepted} {refused}");
}

/// Outcomes that alternate, so that each adds a retry span.
fn outcomes(first_offset: u64, stored: u64) -> Vec<AppendOutcome> {
    let row = |disposition, offset| AppendOutcome {
        disposition,
        offset: Offset::new(offset),
    };
    (0..stored)
        .flat_map(|at| {
            [
                row(AppendDisposition::Stored, first_offset + at),
                row(AppendDisposition::Duplicate, 0),
            ]
        })
        .collect()
}

#[test]
fn a_group_of_resolved_appends_ends_as_they_would_one_by_one() {
    let limits = OperationLimits::default();
    let proofs = [RetryFingerprint::from_bytes([0x41; 32]); 8];
    // The total is reached after no, one, or several of the group's appends.
    for max_retry_spans in 14..32 {
        let mut state = CanonicalState::new(StateLimits {
            max_retry_spans,
            max_producer_retry_spans: 2,
            ..StateLimits::default()
        });
        let mut identities = MemoryIdentityIndex::new(64);
        let resolve = |state: &CanonicalState, producer, stored| {
            let live = state.partition(partition()).unwrap();
            let session = live.producer(producer).unwrap();
            let batch = AppendBatchSummary {
                partition: partition(),
                owner_epoch: live.owner_epoch,
                producer_id: producer,
                producer_epoch: session.producer_epoch,
                first_sequence: session.next_producer_sequence,
                first_offset: live.next_offset,
                record_count: stored as usize,
                nonzero_message_ids: true,
            };
            (batch, outcomes(live.next_offset.get(), stored))
        };
        for body in [
            create(),
            opened_first(1, writer(0)),
            opened_first(2, writer(1)),
        ] {
            let plan = state
                .prepare(state.revision() + 1, &body, &identities)
                .unwrap();
            state.apply(plan, &mut identities).unwrap();
        }
        let mut one_by_one = |state: &mut CanonicalState, producer, stored: u64| {
            let number = state.revision() + 1;
            let (batch, rows) = resolve(state, producer, stored);
            let results =
                AppendResults::classified(1, &rows, &proofs[..stored as usize], limits).unwrap();
            let plan = state.prepare_resolved_append_summary(number, batch, results)?;
            state.apply(plan, &mut identities).unwrap();
            Ok::<_, StateError>((number, batch, rows))
        };
        one_by_one(&mut state, writer(0), 4).unwrap();
        one_by_one(&mut state, writer(1), 2).unwrap();
        let base = CanonicalImages::from_checkpoint(state.clone(), MemoryIdentityIndex::new(64), 8);

        let group: Vec<_> = [
            (writer(0), 1),
            (writer(1), 2),
            (writer(0), 3),
            (writer(1), 1),
        ]
        .into_iter()
        .map(|(producer, stored)| one_by_one(&mut state, producer, stored).unwrap())
        .collect();
        let group: Vec<_> = group
            .iter()
            .map(|(number, batch, rows)| {
                let proofs = &proofs[..batch.record_count];
                let results = AppendResults::classified(1, rows, proofs, limits).unwrap();
                (*number, *batch, results)
            })
            .collect();
        let mut images = base;
        let prepared = images.prepare_resolved_append_group(&group).unwrap();
        images.install_prepared_group(prepared).unwrap();
        assert_eq!(images.speculative(), &state, "limit {max_retry_spans}");
    }
}

fn opened_first(id: u8, producer: ProducerId) -> OperationBody<'static> {
    OperationBody::OpenProducer(OpenProducer {
        partition: partition(),
        producer_id: producer,
        expected_epoch: None,
        new_epoch: ProducerEpoch::new(1),
        operation_id: operation(id),
    })
}

#[test]
fn a_producer_keeps_the_results_of_its_last_appends_only() {
    let mut images = base();
    for _ in 0..10 {
        for producer in [writer(0), writer(1)] {
            let body = next_append(images.speculative(), producer);
            let next = images.speculative().revision() + 1;
            images.admit(next, &body).unwrap();
            images.commit_through(next).unwrap();
        }
    }
    for (producer, appends) in [(writer(0), 14), (writer(1), 12)] {
        let live = images.committed().partition(partition()).unwrap();
        let live = live.producer(producer).unwrap();
        assert_eq!(live.result_spans().len(), 3);
        assert_eq!(
            live.producer_result_floor,
            ProducerSequence::new(appends - 3)
        );
        for sequence in 0..appends {
            let kept = live.result_offset(ProducerSequence::new(sequence));
            assert_eq!(kept.is_some(), sequence >= appends - 3);
        }
    }
    // A producer without history has room, although two hold their limit.
    let body = next_append(images.speculative(), writer(2));
    let next = images.speculative().revision() + 1;
    images.admit(next, &body).unwrap();
}
