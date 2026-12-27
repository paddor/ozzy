#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "test code"
)]

use std::time::Duration;

use ozzy_proto::{GroupId, RequestId};
use ozzy_replication::flow::{
    Channel, FlowError, Operation, ProbeTiming, ReceiveEpoch, Receiver, StatusOutcome,
    TransmitError, Transmitter,
};
use ozzy_replication::{Digest, OpNumber, PipelineLimits, Prefix, Scope};

fn channel(epoch: u128) -> Channel {
    Channel {
        scope: Scope {
            group_id: GroupId::from_bytes([1; 16]),
            configuration_epoch: 1,
            configuration_digest: Digest::from_bytes([2; 32]),
            view: 0,
        },
        epoch: ReceiveEpoch::new(epoch).unwrap(),
    }
}

fn ms(value: u64) -> Duration {
    Duration::from_millis(value)
}

fn pair() -> (Transmitter, Receiver) {
    let limits = PipelineLimits {
        max_operations: 4,
        max_body_bytes: 100,
    };
    let receiver = Receiver::new(channel(1), Prefix::GENESIS, limits).unwrap();
    let mut sender = Transmitter::new(
        channel(1).scope,
        limits,
        RequestId::from_bytes([3; 16]),
        ProbeTiming {
            initial: ms(10),
            maximum: ms(80),
        },
        ms(0),
    )
    .unwrap();
    let probe = sender
        .poll_probe(Prefix::GENESIS, false, ms(0))
        .unwrap()
        .unwrap();
    let StatusOutcome::Verify = sender
        .observe(receiver.report(), Some(probe.request_id), ms(0))
        .unwrap()
    else {
        panic!("new epoch needs independent history verification");
    };
    let request = sender.candidate().unwrap();
    assert!(
        sender
            .open_verified(request, Prefix::GENESIS, Prefix::GENESIS, ms(0))
            .unwrap()
    );
    (sender, receiver)
}

fn operations() -> [Operation; 4] {
    let mut previous = Prefix::GENESIS;
    std::array::from_fn(|index| {
        let operation = Operation {
            prefix: Prefix {
                op: OpNumber(index as u64 + 1),
                digest: Digest::from_bytes([index as u8 + 4; 32]),
            },
            previous_digest: previous.digest,
            body_bytes: 25,
        };
        previous = operation.prefix;
        operation
    })
}

#[test]
fn fresh_receipt_epoch_starts_a_correlated_probe_without_trusting_the_hint() {
    let (mut sender, mut receiver) = pair();
    let ops = operations();
    sender.observe(receiver.report(), None, ms(1)).unwrap();
    sender.record_send(&ops).unwrap();
    receiver.retain(channel(1), &ops).unwrap();
    sender.observe(receiver.report(), None, ms(2)).unwrap();
    receiver.release(ops[3].prefix).unwrap();
    receiver
        .retract(channel(2).epoch, receiver.report().received)
        .unwrap();

    assert_eq!(
        sender.observe(receiver.report(), None, ms(3)).unwrap(),
        StatusOutcome::Ignored
    );
    assert_eq!(sender.sender().unwrap().channel(), channel(1));
    assert_eq!(sender.sender().unwrap().available().max_operations, 4);
    assert!(sender.candidate().is_none());
    assert_eq!(sender.poll_probe(ops[3].prefix, true, ms(3)).unwrap(), None);
    let probe = sender
        .poll_probe(ops[3].prefix, false, ms(3))
        .unwrap()
        .expect("renewed credit must not wait for the periodic probe timer");

    sender.observe(receiver.report(), None, ms(4)).unwrap();
    assert_eq!(sender.pending_probe(), Some(probe));
    assert_eq!(
        sender.poll_probe(ops[3].prefix, false, ms(4)).unwrap(),
        None
    );
    assert_eq!(
        sender
            .observe(receiver.report(), Some(probe.request_id), ms(4))
            .unwrap(),
        StatusOutcome::Verify
    );
    assert_eq!(sender.sender().unwrap().channel(), channel(1));
    assert!(
        sender
            .open_verified(
                sender.candidate().unwrap(),
                ops[3].prefix,
                ops[3].prefix,
                ms(4),
            )
            .unwrap()
    );
    assert_eq!(sender.sender().unwrap().channel(), channel(2));
    assert_eq!(sender.sender().unwrap().available().max_operations, 4);
}

#[test]
fn replacement_hint_retries_live_probe_once_and_preserves_history_check() {
    let (mut sender, mut receiver) = pair();
    let probe = sender
        .poll_probe(Prefix::GENESIS, false, ms(10))
        .unwrap()
        .unwrap();
    receiver
        .retract(channel(2).epoch, receiver.report().received)
        .unwrap();
    sender.observe(receiver.report(), None, ms(11)).unwrap();
    assert_eq!(sender.pending_probe(), Some(probe));
    assert_eq!(
        sender.poll_probe(Prefix::GENESIS, false, ms(11)).unwrap(),
        Some(probe)
    );
    sender
        .observe(receiver.report(), Some(probe.request_id), ms(12))
        .unwrap();
    let candidate = sender.candidate().unwrap();
    sender.observe(receiver.report(), None, ms(13)).unwrap();
    assert_eq!(sender.candidate(), Some(candidate));
    assert_eq!(sender.pending_probe(), Some(probe));
    assert_eq!(
        sender.poll_probe(Prefix::GENESIS, false, ms(13)).unwrap(),
        None
    );
    assert!(
        sender
            .open_verified(candidate, Prefix::GENESIS, Prefix::GENESIS, ms(13))
            .unwrap()
    );
}

/// The history that a repair needs may be retired, so that nothing could ever
/// finish it. A receiver that starts over beyond it gets its probe at once.
#[test]
fn a_new_channel_ends_the_repair_of_the_one_before() {
    let (mut sender, mut receiver) = pair();
    let ops = operations();
    sender.record_send(&ops).unwrap();
    let probe = sender
        .poll_probe(ops[3].prefix, false, ms(10))
        .unwrap()
        .unwrap();
    sender
        .observe(receiver.report(), Some(probe.request_id), ms(11))
        .unwrap();
    assert!(sender.repair(false).is_some());

    receiver.reinitialize(channel(2), ops[3].prefix).unwrap();
    sender.observe(receiver.report(), None, ms(12)).unwrap();
    assert_eq!(sender.repair(false), None);
    let probe = sender
        .poll_probe(ops[3].prefix, false, ms(12))
        .unwrap()
        .expect("nothing holds the probe up");
    sender
        .observe(receiver.report(), Some(probe.request_id), ms(13))
        .unwrap();
    let candidate = sender.candidate().unwrap();
    let end = ops[3].prefix;
    assert!(sender.open_verified(candidate, end, end, ms(13)).unwrap());
    assert_eq!(sender.repair(false), None);
}

#[test]
fn new_unsent_work_advertises_receive_demand_without_timer_delay_or_repair() {
    let (mut sender, mut receiver) = pair();
    let ops = operations();
    let probe = sender
        .poll_probe(ops[0].prefix, false, ms(1))
        .unwrap()
        .expect("new work must advertise demand before the idle probe deadline");
    assert_eq!(probe.tail, Prefix::GENESIS);
    assert_eq!(probe.available, ops[0].prefix.op);
    sender
        .observe(receiver.report(), Some(probe.request_id), ms(1))
        .unwrap();
    assert_eq!(
        sender.poll_probe(ops[0].prefix, false, ms(2)).unwrap(),
        None
    );
    assert!(sender.repair(false).is_none());
    sender.observe(receiver.report(), None, ms(2)).unwrap();
    sender.record_send(&ops[..1]).unwrap();
    receiver.retain(channel(1), &ops[..1]).unwrap();
    assert_eq!(receiver.report().received, ops[0].prefix);
}

#[test]
fn broadcast_new_work_waits_for_the_probe_delay() {
    let (mut sender, _receiver) = pair();
    sender.enable_broadcast();
    let ops = operations();
    // The opening exchange completed at 0 ms; receipt of PUB work comes unasked.
    assert_eq!(
        sender.poll_probe(ops[0].prefix, false, ms(1)).unwrap(),
        None
    );
    assert_eq!(sender.next_probe(), Some(ms(10)));
    let probe = sender
        .poll_probe(ops[0].prefix, false, ms(10))
        .unwrap()
        .expect("a due probe still looks for loss");
    assert_eq!(probe.available, ops[0].prefix.op);
}

#[test]
fn availability_hint_cannot_extend_repair_into_work_sent_after_the_probe() {
    let (mut sender, receiver) = pair();
    let ops = operations();
    sender.record_send(&ops[..1]).unwrap();
    let probe = sender
        .poll_probe(ops[3].prefix, false, ms(10))
        .unwrap()
        .unwrap();
    assert_eq!(probe.tail, ops[0].prefix);
    assert_eq!(probe.available, ops[3].prefix.op);
    sender.record_send(&ops[1..3]).unwrap();
    sender
        .observe(receiver.report(), Some(probe.request_id), ms(11))
        .unwrap();
    assert_eq!(sender.repair(false).unwrap().through, ops[0].prefix);
    assert_eq!(sender.sender().unwrap().sent(), ops[2].prefix);
}

#[test]
fn replacing_session_preserves_spent_credit_and_fences_pending_history_verification() {
    let (mut sender, receiver) = pair();
    let ops = operations();
    sender.record_send(&ops).unwrap();
    let old = sender
        .poll_probe(ops[3].prefix, false, ms(10))
        .unwrap()
        .unwrap();
    let replacement = Receiver::new(
        channel(2),
        Prefix::GENESIS,
        PipelineLimits {
            max_operations: 4,
            max_body_bytes: 100,
        },
    )
    .unwrap();
    assert_eq!(
        sender
            .observe(replacement.report(), Some(old.request_id), ms(10))
            .unwrap(),
        StatusOutcome::Verify
    );
    let candidate = sender.candidate().unwrap();
    let before = sender.sender().unwrap().available();
    sender.replace_session(ms(11)).unwrap();
    assert_eq!(sender.sender().unwrap().available(), before);
    assert_eq!(sender.sender().unwrap().sent(), ops[3].prefix);
    assert_eq!(sender.sender().unwrap().outstanding().count(), 4);
    assert!(sender.candidate().is_none());
    assert!(
        !sender
            .open_verified(candidate, Prefix::GENESIS, Prefix::GENESIS, ms(11))
            .unwrap()
    );
    let current = sender
        .poll_probe(ops[3].prefix, false, ms(11))
        .unwrap()
        .unwrap();
    assert_ne!(current.request_id, old.request_id);
    assert_eq!(
        sender
            .observe(replacement.report(), Some(old.request_id), ms(11))
            .unwrap(),
        StatusOutcome::Ignored
    );
    // The same receiver still owns the original ledger. Reconnection provides
    // no fresh credit; its correlated report requests repair of the lost tail.
    sender
        .observe(receiver.report(), Some(current.request_id), ms(11))
        .unwrap();
    assert_eq!(sender.repair(false).unwrap().through, ops[3].prefix);
    let repair = sender.repair(false);
    sender.replace_session(ms(12)).unwrap();
    assert_eq!(sender.repair(false), repair);
    assert_eq!(sender.sender().unwrap().available(), before);
}

#[test]
fn delayed_disk_after_receipt_never_schedules_payload_repair() {
    let (mut sender, mut receiver) = pair();
    let ops = operations();
    sender.record_send(&ops).unwrap();
    receiver.retain(channel(1), &ops).unwrap();
    sender.observe(receiver.report(), None, ms(0)).unwrap();
    for instant in (10..=1_000).step_by(10) {
        let probe = sender
            .poll_probe(ops[3].prefix, false, ms(instant))
            .unwrap()
            .unwrap();
        sender
            .observe(receiver.report(), Some(probe.request_id), ms(instant))
            .unwrap();
        assert_eq!(sender.repair(false), None);
        assert_eq!(sender.sender().unwrap().outstanding().count(), 0);
        // No application release and no durable vote have occurred.
    }
}

#[test]
fn lost_tail_and_lost_repair_retry_only_after_correlated_gap_reports() {
    let (mut sender, mut receiver) = pair();
    let ops = operations();
    sender.record_send(&ops).unwrap();
    receiver.retain(channel(1), &ops[..1]).unwrap();
    sender.observe(receiver.report(), None, ms(1)).unwrap();
    assert_eq!(sender.repair(false), None); // Partial receipt alone is not loss evidence.
    let probe = sender
        .poll_probe(ops[3].prefix, false, ms(10))
        .unwrap()
        .unwrap();
    assert_eq!(sender.repair(false), None); // Timer emits no payload action.
    let retry = sender
        .poll_probe(ops[3].prefix, false, ms(20))
        .unwrap()
        .unwrap();
    assert_eq!(retry, probe); // First response was lost.
    sender
        .observe(receiver.report(), Some(probe.request_id), ms(21))
        .unwrap();
    let repair = sender.repair(false).unwrap();
    assert_eq!(repair.after, ops[0].prefix);
    assert_eq!(repair.through, ops[3].prefix);
    assert_eq!(sender.repair(true), None); // Locally queued data cannot be duplicated.
    assert_eq!(
        sender.poll_probe(ops[3].prefix, false, ms(100)).unwrap(),
        None
    );
    sender.record_repair(repair, ops[1].prefix).unwrap();
    receiver.retain(channel(1), &ops[1..2]).unwrap();
    sender.observe(receiver.report(), None, ms(101)).unwrap();
    let remaining = sender.repair(false).unwrap();
    assert_eq!(remaining.after, ops[1].prefix);
    sender.record_repair(remaining, ops[3].prefix).unwrap(); // Lost retry packet.
    assert_eq!(sender.sender().unwrap().outstanding().count(), 2);
    // Receipt progress at 101 ms holds the probe one delay.
    assert_eq!(
        sender.poll_probe(ops[3].prefix, false, ms(102)).unwrap(),
        None
    );
    let probe = sender
        .poll_probe(ops[3].prefix, false, ms(111))
        .unwrap()
        .unwrap();
    sender
        .observe(receiver.report(), Some(probe.request_id), ms(112))
        .unwrap();
    let repair = sender.repair(false).unwrap();
    assert_eq!(repair.after, ops[1].prefix);
    receiver.retain(channel(1), &ops[2..]).unwrap();
    sender.record_repair(repair, ops[3].prefix).unwrap();
    sender.observe(receiver.report(), None, ms(113)).unwrap();
    assert_eq!(sender.sender().unwrap().received(), ops[3].prefix);
    assert_eq!(sender.sender().unwrap().outstanding().count(), 0);
    assert_eq!(receiver.report().received_bytes, 100);
}

#[test]
fn lost_receipt_recovers_without_retransmitting_retained_bodies() {
    let (mut sender, mut receiver) = pair();
    let ops = operations();
    sender.record_send(&ops).unwrap();
    receiver.retain(channel(1), &ops).unwrap(); // Lost unsolicited receipt.
    let probe = sender
        .poll_probe(ops[3].prefix, false, ms(10))
        .unwrap()
        .unwrap();
    sender
        .observe(receiver.report(), Some(probe.request_id), ms(10))
        .unwrap();
    assert_eq!(sender.repair(false), None);
    let next = Operation {
        prefix: Prefix {
            op: OpNumber(5),
            digest: Digest::from_bytes([8; 32]),
        },
        previous_digest: ops[3].prefix.digest,
        body_bytes: 25,
    };
    sender.record_send(&[next]).unwrap();
    assert_eq!(
        receiver.retain(channel(1), &[next]),
        Err(FlowError::Capacity)
    );
    let receipt = receiver.report();
    receiver.release(ops[0].prefix).unwrap();
    assert_eq!(receiver.report(), receipt); // No remote capacity update exists.
    receiver.retain(channel(1), &[next]).unwrap();
}

#[test]
fn replacement_epoch_needs_current_correlation_and_both_history_boundaries() {
    let (mut sender, mut receiver) = pair();
    let ops = operations();
    sender.record_send(&ops[..2]).unwrap();
    receiver.retain(channel(1), &ops[..2]).unwrap();
    sender.observe(receiver.report(), None, ms(1)).unwrap();
    receiver.retract(channel(2).epoch, ops[0].prefix).unwrap();
    assert_eq!(
        sender.observe(receiver.report(), None, ms(2)).unwrap(),
        StatusOutcome::Ignored
    );
    assert_eq!(sender.sender().unwrap().channel(), channel(1));
    let probe = sender
        .poll_probe(ops[1].prefix, false, ms(10))
        .unwrap()
        .unwrap();
    let StatusOutcome::Verify = sender
        .observe(receiver.report(), Some(probe.request_id), ms(11))
        .unwrap()
    else {
        panic!("new epoch");
    };
    receiver.retract(channel(3).epoch, Prefix::GENESIS).unwrap();
    let old = sender.candidate().unwrap();
    let StatusOutcome::Verify = sender
        .observe(receiver.report(), Some(probe.request_id), ms(12))
        .unwrap()
    else {
        panic!("new epoch");
    };
    let current = sender.candidate().unwrap();
    assert!(
        !sender
            .open_verified(old, Prefix::GENESIS, ops[0].prefix, ms(12))
            .unwrap()
    );
    for (base, received) in [
        (ops[0].prefix, Prefix::GENESIS),
        (Prefix::GENESIS, ops[0].prefix),
    ] {
        assert_eq!(
            sender.open_verified(current, base, received, ms(12)),
            Err(TransmitError::Flow(FlowError::History))
        );
        assert_eq!(sender.sender().unwrap().channel(), channel(1));
    }
    assert!(
        sender
            .open_verified(current, Prefix::GENESIS, Prefix::GENESIS, ms(12))
            .unwrap()
    );
    sender.record_send(&ops[..2]).unwrap();
    receiver.retain(channel(3), &ops[..2]).unwrap();
    assert_eq!(
        sender
            .observe(receiver.report(), Some(probe.request_id), ms(13))
            .unwrap(),
        StatusOutcome::Ignored
    );
    assert_eq!(sender.sender().unwrap().outstanding().count(), 2);
    sender.observe(receiver.report(), None, ms(13)).unwrap();
    assert_eq!(sender.sender().unwrap().outstanding().count(), 0);
}

#[test]
fn local_backpressure_and_new_views_fence_probe_and_repair_ownership() {
    let (mut sender, receiver) = pair();
    let ops = operations();
    sender.record_send(&ops).unwrap();
    assert_eq!(
        sender.poll_probe(ops[3].prefix, true, ms(10)).unwrap(),
        None
    );
    let probe = sender
        .poll_probe(ops[3].prefix, false, ms(20))
        .unwrap()
        .unwrap();
    sender
        .observe(receiver.report(), Some(probe.request_id), ms(21))
        .unwrap();
    let old_repair = sender.repair(false).unwrap();
    sender
        .change_scope(
            Scope {
                view: 1,
                ..channel(1).scope
            },
            ms(22),
        )
        .unwrap();
    assert!(sender.sender().is_none());
    assert_eq!(sender.repair(false), None);
    assert_eq!(
        sender.record_repair(old_repair, ops[0].prefix),
        Err(FlowError::Channel)
    );
    assert_eq!(
        sender
            .observe(receiver.report(), Some(probe.request_id), ms(23))
            .unwrap(),
        StatusOutcome::Ignored
    );
    assert_eq!(sender.record_send(&ops), Err(FlowError::Channel));
    let next = sender
        .poll_probe(Prefix::GENESIS, false, ms(23))
        .unwrap()
        .unwrap();
    assert_ne!(next.request_id, probe.request_id);
    assert_eq!(next.scope.view, 1);
}

#[test]
fn broadcast_progress_requires_history_but_no_send_reservations() {
    let (mut sender, mut receiver) = pair();
    sender.enable_broadcast();
    let ops = operations();
    receiver.retain(channel(1), &ops[..2]).unwrap();
    assert_eq!(
        sender.observe(receiver.report(), None, ms(1)).unwrap(),
        StatusOutcome::Verify
    );
    assert_eq!(sender.sender().unwrap().received(), Prefix::GENESIS);
    let request = sender.candidate().unwrap();
    assert!(matches!(
        sender.open_verified(request, Prefix::GENESIS, ops[0].prefix, ms(1)),
        Err(TransmitError::Flow(FlowError::History))
    ));
    assert!(
        sender
            .open_verified(request, Prefix::GENESIS, ops[1].prefix, ms(1))
            .unwrap()
    );
    assert_eq!(sender.sender().unwrap().received(), ops[1].prefix);
    assert_eq!(sender.sender().unwrap().outstanding().count(), 0);
    assert_eq!(sender.sender().unwrap().available().max_body_bytes, 100);
    assert_eq!(
        sender.observe(receiver.report(), None, ms(2)).unwrap(),
        StatusOutcome::Ignored
    );
    assert!(!sender.needs_catch_up());
}

#[test]
fn lost_unreserved_publication_opens_bounded_peer_repair() {
    let (mut sender, mut receiver) = pair();
    sender.enable_broadcast();
    let ops = operations();
    let probe = sender
        .poll_probe(ops[3].prefix, false, ms(10))
        .unwrap()
        .unwrap();
    assert_eq!(probe.tail, ops[3].prefix);
    sender
        .observe(receiver.report(), Some(probe.request_id), ms(10))
        .unwrap();
    assert!(sender.needs_catch_up());
    sender.record_send(&ops[..2]).unwrap();
    receiver.retain(channel(1), &ops[..2]).unwrap();
    sender.observe(receiver.report(), None, ms(11)).unwrap();
    assert_eq!(sender.sender().unwrap().available().max_operations, 4);
    sender.record_send(&ops[2..]).unwrap();
    assert!(!sender.needs_catch_up());
    // The PEER repair packet was lost too. Retry after receipt has been quiet.
    let probe = sender
        .poll_probe(ops[3].prefix, false, ms(91))
        .unwrap()
        .unwrap();
    sender
        .observe(receiver.report(), Some(probe.request_id), ms(91))
        .unwrap();
    let repair = sender.repair(false).unwrap();
    assert_eq!(repair.after, ops[1].prefix);
    assert_eq!(repair.through, ops[3].prefix);
    receiver.retain(channel(1), &ops[2..]).unwrap();
    sender.observe(receiver.report(), None, ms(92)).unwrap();
    assert_eq!(sender.repair(false), None);
    assert_eq!(sender.sender().unwrap().available().max_body_bytes, 100);
}

#[test]
fn broadcast_overtaking_peer_repair_retires_only_verified_reservations() {
    let (mut sender, mut receiver) = pair();
    sender.enable_broadcast();
    let ops = operations();
    sender.record_send(&ops[..2]).unwrap();
    receiver.retain(channel(1), &ops).unwrap();
    assert_eq!(
        sender.observe(receiver.report(), None, ms(1)).unwrap(),
        StatusOutcome::Verify
    );
    assert_eq!(sender.sender().unwrap().outstanding().count(), 2);
    let request = sender.candidate().unwrap();
    sender
        .open_verified(request, Prefix::GENESIS, ops[3].prefix, ms(1))
        .unwrap();
    assert_eq!(sender.sender().unwrap().outstanding().count(), 0);
    assert_eq!(sender.sender().unwrap().available().max_operations, 4);
    let mut invalid = receiver.report();
    invalid.revision += 1;
    invalid.received_bytes -= 1;
    assert!(sender.observe(invalid, None, ms(2)).is_err());
    receiver.release(ops[3].prefix).unwrap();
    sender.observe(receiver.report(), None, ms(3)).unwrap();
    assert_eq!(sender.sender().unwrap().available().max_operations, 4);
}

#[test]
fn broadcast_receiver_epoch_and_scope_still_require_fences() {
    let (mut sender, mut receiver) = pair();
    sender.enable_broadcast();
    let ops = operations();
    receiver.retain(channel(1), &ops[..1]).unwrap();
    sender.observe(receiver.report(), None, ms(1)).unwrap();
    let stale = sender.candidate().unwrap();
    sender
        .change_scope(
            Scope {
                view: 1,
                ..channel(1).scope
            },
            ms(2),
        )
        .unwrap();
    assert!(
        !sender
            .open_verified(stale, Prefix::GENESIS, ops[0].prefix, ms(2))
            .unwrap()
    );
    assert_eq!(
        sender.observe(receiver.report(), None, ms(2)).unwrap(),
        StatusOutcome::Ignored
    );
    assert!(!sender.needs_catch_up());
    let (mut sender, mut receiver) = pair();
    sender.enable_broadcast();
    receiver.reinitialize(channel(2), Prefix::GENESIS).unwrap();
    receiver.retain(channel(2), &ops[..1]).unwrap();
    assert_eq!(
        sender.observe(receiver.report(), None, ms(1)).unwrap(),
        StatusOutcome::Ignored
    );
    let probe = sender
        .poll_probe(ops[0].prefix, false, ms(10))
        .unwrap()
        .unwrap();
    assert_eq!(
        sender
            .observe(receiver.report(), Some(probe.request_id), ms(10))
            .unwrap(),
        StatusOutcome::Verify
    );
    let request = sender.candidate().unwrap();
    sender
        .open_verified(request, Prefix::GENESIS, ops[0].prefix, ms(10))
        .unwrap();
    assert_eq!(sender.sender().unwrap().channel(), channel(2));
}

#[test]
fn delayed_publication_verification_cannot_erase_newer_peer_reservations() {
    let (mut sender, mut receiver) = pair();
    sender.enable_broadcast();
    let ops = operations();
    receiver.retain(channel(1), &ops[..1]).unwrap();
    sender.observe(receiver.report(), None, ms(1)).unwrap();
    let delayed = sender.candidate().unwrap();
    sender.record_send(&ops).unwrap();
    receiver.retain(channel(1), &ops[1..2]).unwrap();
    sender.observe(receiver.report(), None, ms(2)).unwrap();
    assert!(
        !sender
            .open_verified(delayed, Prefix::GENESIS, ops[0].prefix, ms(3))
            .unwrap()
    );
    assert_eq!(sender.sender().unwrap().received(), ops[1].prefix);
    assert_eq!(sender.sender().unwrap().outstanding().count(), 2);
    assert_eq!(sender.sender().unwrap().available().max_body_bytes, 50);
}

#[test]
fn held_publication_bounds_correlated_repair_before_its_predecessor() {
    let (mut sender, receiver) = pair();
    sender.enable_broadcast();
    let ops = operations();
    let probe = sender
        .poll_probe(ops[3].prefix, false, ms(10))
        .unwrap()
        .unwrap();
    sender
        .observe_with_repair_limit(
            receiver.report(),
            Some(probe.request_id),
            Some(ops[0].prefix.op),
            ms(10),
        )
        .unwrap();
    assert_eq!(sender.catch_up_through(), Some(ops[0].prefix.op));
    assert_eq!(sender.record_send(&ops[..2]), Err(FlowError::Capacity));
    sender.record_send(&ops[..1]).unwrap();
    assert!(!sender.needs_catch_up());
    // PUB has operations 2..4 buffered. Repair must stop after operation 1.
    let probe = sender
        .poll_probe(ops[3].prefix, false, ms(80))
        .unwrap()
        .unwrap();
    sender
        .observe_with_repair_limit(
            receiver.report(),
            Some(probe.request_id),
            Some(ops[0].prefix.op),
            ms(80),
        )
        .unwrap();
    assert_eq!(sender.repair(false).unwrap().through, ops[0].prefix);
}

#[test]
fn capacity_blocked_publication_requests_no_missing_data() {
    let (mut sender, mut receiver) = pair();
    sender.enable_broadcast();
    let ops = operations();
    receiver.retain(channel(1), &ops[..1]).unwrap();
    sender.observe(receiver.report(), None, ms(1)).unwrap();
    let candidate = sender.candidate().unwrap();
    sender
        .open_verified(candidate, Prefix::GENESIS, ops[0].prefix, ms(1))
        .unwrap();
    // Receipt at 1 ms holds the probe one delay.
    let probe = sender
        .poll_probe(ops[3].prefix, false, ms(11))
        .unwrap()
        .unwrap();
    sender
        .observe_with_repair_limit(
            receiver.report(),
            Some(probe.request_id),
            Some(ops[0].prefix.op),
            ms(11),
        )
        .unwrap();
    assert!(!sender.needs_catch_up());
    assert_eq!(sender.repair(false), None);
}

#[test]
fn advancing_peer_catch_up_is_not_retransmitted_by_a_probe() {
    let (mut sender, mut receiver) = pair();
    sender.enable_broadcast();
    let ops = operations();
    sender.record_send(&ops).unwrap();
    for index in 0..3 {
        // Unasked receipt holds the probe one delay; it then runs while the
        // peer still advances.
        let at = 10 + index as u64 * 20;
        receiver.retain(channel(1), &ops[index..=index]).unwrap();
        sender.observe(receiver.report(), None, ms(at - 1)).unwrap();
        let probe = sender
            .poll_probe(ops[3].prefix, false, ms(at + 9))
            .unwrap()
            .unwrap();
        sender
            .observe(receiver.report(), Some(probe.request_id), ms(at + 9))
            .unwrap();
        assert_eq!(sender.repair(false), None);
    }
    // A genuinely missing final PEER chunk still retries after receipt stops.
    let probe = sender
        .poll_probe(ops[3].prefix, false, ms(140))
        .unwrap()
        .unwrap();
    sender
        .observe(receiver.report(), Some(probe.request_id), ms(140))
        .unwrap();
    let repair = sender.repair(false).unwrap();
    assert_eq!(repair.after, ops[2].prefix);
    assert_eq!(repair.through, ops[3].prefix);
}

#[test]
fn unasked_publication_receipts_hold_the_loss_probe() {
    let (mut sender, mut receiver) = pair();
    sender.enable_broadcast();
    let ops = operations();
    for (index, at) in [(0, 6), (1, 14), (2, 22)] {
        receiver.retain(channel(1), &ops[index..=index]).unwrap();
        assert_eq!(
            sender.observe(receiver.report(), None, ms(at)).unwrap(),
            StatusOutcome::Verify
        );
        let request = sender.candidate().unwrap();
        assert!(
            sender
                .open_verified(request, Prefix::GENESIS, ops[index].prefix, ms(at))
                .unwrap()
        );
        assert_eq!(sender.next_probe(), Some(ms(at + 10)));
        assert_eq!(
            sender.poll_probe(ops[3].prefix, false, ms(at + 5)).unwrap(),
            None
        );
    }
    // The last publication was lost: receipt stops, and the probe follows.
    assert!(
        sender
            .poll_probe(ops[3].prefix, false, ms(32))
            .unwrap()
            .is_some()
    );
}
