use super::writeback::{
    Replica, admit, finish, prepare, replica_with_pending, settle, synchronize,
};
use super::*;
use crate::replica_journal::owned::spare::Spare;
use crate::replica_journal::{OwnedWriteStep, ProposalValidation, ShardJournalConfig};
use ozzy_journal::operation::{CanonicalOperation, OperationKind};
use ozzy_replication::{Admission, OpNumber};

/// A buffer holding one operation of `kind`; only its kind is read.
fn single(replica: &Replica, kind: OperationKind) -> AppendBuffer {
    let mut buffer = replica.journal.lease_append_buffer().unwrap();
    buffer
        .push(CanonicalOperation {
            group_id: GroupId::from_bytes([7; 16]),
            configuration_epoch: 1,
            original_view: 0,
            op_number: 1,
            previous_digest: Digest::ZERO,
            kind,
            body: &[1; 16],
        })
        .unwrap();
    buffer
}

fn room(replica: &mut Replica, kind: OperationKind) -> Result<(), JournalError> {
    let buffer = single(replica, kind);
    replica.journal.check_room(&buffer)
}

fn write(controller: &mut Controller, replica: &mut Replica, groups: usize) {
    for _ in 0..groups {
        let work = prepare(replica);
        finish(controller, replica, work);
    }
}

/// Admit, write, and settle `groups` one-operation groups.
fn fill(controller: &mut Controller, replica: &mut Replica, groups: usize) {
    let (_, _, done) = admit(controller, replica, groups);
    write(controller, replica, groups);
    settle(replica, done);
}

/// Roll once nothing waits to be written, or a queued group needs the roll.
fn roll(controller: &mut Controller, replica: &mut Replica) {
    assert!(matches!(
        replica.journal.prepare_write().unwrap(),
        OwnedWriteStep::Idle | OwnedWriteStep::RollRequired
    ));
    let work = replica.journal.begin_roll(16).unwrap();
    let done = drive(controller, work.publish());
    replica.journal.complete_roll(done).unwrap();
    ready_spare(controller, &mut replica.journal);
}

/// Run the space jobs the shard would start at `now`; `true` when one of
/// them allocated the spare.
fn spare_job(controller: &mut Controller, replica: &mut Replica, now: u64) -> bool {
    space_jobs(controller, &mut replica.journal, now)
}

/// A lazy spare leaves an empty partition with its one segment: it is
/// allocated once the active segment is a quarter full, or when a write
/// waits for it.
#[test]
fn a_lazy_spare_waits_for_the_fill_mark_or_a_held_write() {
    let (mut controller, io) = setup();
    // One operation per 4 KiB group in a 32 KiB segment: the mark is 8 KiB.
    let mut replica = replica_with_pending(&mut controller, io, 0, 16, 64);
    // The fixture allocated a spare. This store starts without one.
    replica.journal.space.spare = Spare::default();
    assert!(!spare_job(&mut controller, &mut replica, 0));
    assert!(!replica.journal.space.spare.ready());
    // Records still fit beside the reserve a missing spare calls for.
    assert!(room(&mut replica, OperationKind::Barrier).is_ok());
    fill(&mut controller, &mut replica, 2);
    assert!(spare_job(&mut controller, &mut replica, 0));
    assert!(replica.journal.space.spare.ready());

    // A roll takes the spare. The new segment is empty, so the next spare
    // waits again, until a write holds for it.
    fill(&mut controller, &mut replica, 5);
    let work = replica.journal.begin_roll(16).unwrap();
    let done = drive(&mut controller, work.publish());
    replica.journal.complete_roll(done).unwrap();
    assert!(!spare_job(&mut controller, &mut replica, 0));
    replica.journal.await_spare().unwrap();
    assert!(spare_job(&mut controller, &mut replica, 0));
    assert!(replica.journal.space.spare.ready());
    drive(&mut controller, replica.journal.shutdown()).unwrap();
}

#[test]
fn full_device_refuses_records_in_the_tail_and_holds_writes_without_faulting() {
    let (mut controller, io) = setup();
    // One operation per 4 KiB group, seven groups per 32 KiB segment.
    let mut replica = replica_with_pending(&mut controller, io, 0, 16, 64);
    fill(&mut controller, &mut replica, 7);
    // Room for metadata, none for another 32 KiB segment. The roll takes
    // the allocated spare; allocating the next one fails without a fault.
    assert_eq!(controller.jobs(), []);
    controller.limit_space(Some(controller.image().used_space() + 16 * 1024));
    let work = replica.journal.begin_roll(16).unwrap();
    let done = drive(&mut controller, work.publish());
    replica.journal.complete_roll(done).unwrap();
    assert!(!replica.journal.space.spare.claim());
    assert!(spare_job(&mut controller, &mut replica, 0));
    assert!(!replica.journal.space.spare.ready());
    assert!(!replica.journal.is_faulted());

    // Records keep out of the active segment's last sixteenth; control
    // requests keep out of its last sixty-fourth.
    fill(&mut controller, &mut replica, 6);
    assert!(room(&mut replica, OperationKind::Barrier).is_ok());
    fill(&mut controller, &mut replica, 1);
    for kind in [OperationKind::Barrier, OperationKind::Progress] {
        assert!(matches!(
            room(&mut replica, kind),
            Err(JournalError::RollCapacity)
        ));
    }
    assert!(room(&mut replica, OperationKind::Trim).is_ok());

    // An operation admitted anyway, as on a follower, holds its write.
    let (_, _, held) = admit(&mut controller, &mut replica, 1);
    assert!(matches!(
        replica.journal.prepare_write().unwrap(),
        OwnedWriteStep::Waiting
    ));
    assert!(!replica.journal.is_faulted());

    // Allocation retries a second after the device was full, or at once
    // after cleanup may have changed the spare.
    assert!(!spare_job(&mut controller, &mut replica, 999));
    assert!(spare_job(&mut controller, &mut replica, 1000));
    assert!(!replica.journal.space.spare.ready());
    replica.journal.space.spare.changed();
    controller.limit_space(None);
    assert!(spare_job(&mut controller, &mut replica, 1001));
    assert!(replica.journal.space.spare.ready());

    // With the spare allocated, the held write rolls and lands.
    assert!(matches!(
        replica.journal.prepare_write().unwrap(),
        OwnedWriteStep::RollRequired
    ));
    roll(&mut controller, &mut replica);
    write(&mut controller, &mut replica, 1);
    settle(&mut replica, held);
    synchronize(&mut controller, &mut replica);
    assert_eq!(
        replica.driver.normal().unwrap().snapshot().journal.durable,
        OpNumber(15)
    );
    drive(&mut controller, replica.journal.shutdown()).unwrap();
}

/// A journal that closes with a write for the next segment looks for space once
/// more. Without any it ends, and lacks a record that it never acknowledged.
#[test]
fn a_closing_journal_does_not_wait_for_room() {
    for room in [true, false] {
        let (mut controller, io) = setup();
        let mut replica = replica_with_pending(&mut controller, io.clone(), 0, 16, 64);
        fill(&mut controller, &mut replica, 7);
        controller.limit_space(Some(controller.image().used_space() + 16 * 1024));
        let work = replica.journal.begin_roll(16).unwrap();
        let rolled = drive(&mut controller, work.publish());
        replica.journal.complete_roll(rolled).unwrap();
        fill(&mut controller, &mut replica, 7);

        let ticket = replica.driver.begin_validation().unwrap();
        let mut buffer = replica.journal.lease_append_buffer().unwrap();
        buffer
            .push(CanonicalOperation {
                group_id: ticket.scope().group_id,
                configuration_epoch: ticket.scope().configuration_epoch,
                original_view: ticket.scope().view,
                op_number: ticket.accepted().op.0 + 1,
                previous_digest: ticket.accepted().digest,
                kind: OperationKind::Barrier,
                body: &[15; 16],
            })
            .unwrap();
        let clock = std::rc::Rc::new(std::cell::Cell::new(0));
        let now = clock.clone();
        let mut journal = replica
            .journal
            .into_shard_journal(ShardJournalConfig::default(), move || now.get())
            .unwrap();
        let validation = journal.validate_append(ticket, buffer).unwrap();
        let validated = shard::complete(&mut controller, &mut journal, validation).unwrap();
        let primary = NodeId::from_bytes([1; 16]);
        let Admission::Write { ticket, .. } = replica
            .driver
            .prepare_validated(primary, ticket, validated.prepared(), Duration::ZERO)
            .unwrap()
        else {
            panic!("write ticket")
        };
        let admitted = journal.admit_append(ticket, validated).unwrap();
        let _held = shard::complete(&mut controller, &mut journal, admitted).unwrap();

        if room {
            controller.limit_space(None);
            clock.set(1000);
        }
        let closed = drive(&mut controller, journal.shutdown());
        assert_eq!(closed.is_ok(), room, "{closed:?}");

        let opened = OwnedJournal::open(replica.config, io, JournalGeneration(100));
        let (journal, startup) = drive(&mut controller, opened).unwrap();
        let accepted = startup.recovered().unwrap().log.accepted.op;
        assert_eq!(accepted, OpNumber(if room { 15 } else { 14 }));
        drive(&mut controller, journal.shutdown()).unwrap();
    }
}

#[test]
fn full_journal_refuses_client_work_then_holds_writes_without_faulting() {
    let (mut controller, io) = setup();
    // One operation per 4 KiB group, seven groups per 32 KiB segment. None
    // applies here, so all 43 stay pending.
    let mut replica = replica_with_pending(&mut controller, io, 0, 16, 64);
    // A leader fills half of what the store may hold.
    replica.journal.limits.metadata.max_segments = 12;
    for _ in 0..2 {
        fill(&mut controller, &mut replica, 7);
        roll(&mut controller, &mut replica);
    }
    fill(&mut controller, &mut replica, 1);

    // Fewer than four segments left: records stop, control requests still
    // pass.
    assert!(matches!(
        room(&mut replica, OperationKind::Barrier),
        Err(JournalError::RollCapacity)
    ));
    assert!(room(&mut replica, OperationKind::Progress).is_ok());
    let mut proposal = replica.journal.lease_proposal_buffer().unwrap();
    proposal.push(OperationKind::Barrier, &[200; 16]).unwrap();
    let ticket = replica.driver.begin_validation().unwrap();
    assert!(matches!(
        drive(
            &mut controller,
            replica.journal.propose_append(ticket, proposal, 777)
        ),
        ProposalValidation::Rejected {
            reason: JournalError::RollCapacity,
            ..
        }
    ));

    // Fewer than two left: control requests stop too. Trims and policy
    // changes free space and always pass.
    fill(&mut controller, &mut replica, 6);
    roll(&mut controller, &mut replica);
    fill(&mut controller, &mut replica, 7);
    roll(&mut controller, &mut replica);
    fill(&mut controller, &mut replica, 1);
    assert!(matches!(
        room(&mut replica, OperationKind::Progress),
        Err(JournalError::RollCapacity)
    ));
    assert!(room(&mut replica, OperationKind::Trim).is_ok());
    assert!(room(&mut replica, OperationKind::PartitionPolicy).is_ok());

    // An operation admitted anyway, as on a follower, holds its write once
    // the store is full too.
    replica.journal.limits.metadata.max_segments = 6;
    fill(&mut controller, &mut replica, 6);
    roll(&mut controller, &mut replica);
    fill(&mut controller, &mut replica, 7);
    let (_, _, held) = admit(&mut controller, &mut replica, 1);
    assert!(matches!(
        replica.journal.prepare_write().unwrap(),
        OwnedWriteStep::Waiting
    ));
    assert!(matches!(
        replica.journal.begin_roll(16),
        Err(JournalError::RollCapacity)
    ));
    assert!(!replica.journal.is_faulted());

    // Room for another segment resumes the held write.
    replica.journal.limits.metadata.max_segments = 7;
    roll(&mut controller, &mut replica);
    write(&mut controller, &mut replica, 1);
    settle(&mut replica, held);
    synchronize(&mut controller, &mut replica);
    assert_eq!(
        replica.driver.normal().unwrap().snapshot().journal.durable,
        OpNumber(43)
    );
    drive(&mut controller, replica.journal.shutdown()).unwrap();
}

/// Space jobs keep the active segment's length a window ahead of its
/// appends, and start over on a new segment. A job a roll overtook changes
/// nothing there, and its failure fences nothing; a failure on the active
/// segment fences the owner.
#[test]
fn the_segment_length_stays_a_window_ahead_of_appends() {
    let (mut controller, io) = setup();
    // One operation per 4 KiB group, seven groups per 32 KiB segment.
    let mut replica = replica_with_pending(&mut controller, io, 0, 16, 64);
    let length = |controller: &Controller, replica: &Replica, id: u64| {
        let path = replica.config.root.join(format!("segments/{id}.log"));
        controller.image().bytes(&path, false).unwrap().len() as u64
    };
    let ahead = |replica: &Replica| {
        let journal = replica.journal.journal.readable().unwrap();
        journal.writer().written_position().end_offset() + 8192
    };
    let fail_extend = |operation: &Operation| {
        if matches!(operation.unprotected(), Operation::Extend { .. }) {
            Effect::FailBefore(std::io::ErrorKind::Other)
        } else {
            Effect::Normal
        }
    };
    // Opening ran the space jobs. The default window reaches past this
    // small segment's capacity.
    assert_eq!(length(&controller, &replica, 1), 32768);
    replica.journal.space.length = crate::replica_journal::owned::length::Length::new(8192);
    fill(&mut controller, &mut replica, 7);
    roll(&mut controller, &mut replica);
    let grown = ahead(&replica);
    assert_eq!(length(&controller, &replica, 2), grown);
    // Half the window left: no growth yet. Less than half: it grows again.
    fill(&mut controller, &mut replica, 1);
    assert!(!space_jobs(&mut controller, &mut replica.journal, 0));
    assert_eq!(length(&controller, &replica, 2), grown);
    fill(&mut controller, &mut replica, 1);
    space_jobs(&mut controller, &mut replica.journal, 0);
    assert_eq!(length(&controller, &replica, 2), ahead(&replica));

    fill(&mut controller, &mut replica, 2);
    let stale = replica.journal.take_space_work(|| 0).unwrap();
    assert!(matches!(stale, space::SpaceWork::Length(_)));
    roll(&mut controller, &mut replica);
    let done = drive_except(&mut controller, stale.run(), None, fail_extend);
    replica.journal.complete_space(done);
    assert!(!replica.journal.is_faulted());
    space_jobs(&mut controller, &mut replica.journal, 0);
    assert_eq!(length(&controller, &replica, 3), ahead(&replica));

    fill(&mut controller, &mut replica, 2);
    let work = replica.journal.take_space_work(|| 0).unwrap();
    let done = drive_except(&mut controller, work.run(), None, fail_extend);
    replica.journal.complete_space(done);
    assert!(replica.journal.is_faulted());
}
