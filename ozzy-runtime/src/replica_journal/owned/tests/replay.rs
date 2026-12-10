use super::writeback::{
    Replica, admit, admit_encoded, confirm, create_partition, finish, prepare, replica,
    replica as replica_at, settle, synchronize,
};
use super::*;
use crate::replica_journal::OwnedReplayRequest as ReplayRequest;
use ozzy_journal::operation::OperationKind;
use ozzy_proto::RequestId;
use ozzy_replication::{LogSource, OpNumber};

fn capture(
    replica: &mut Replica,
    predecessor: Prefix,
    bytes: usize,
) -> super::super::PreparedReplay {
    let ticket = replica.driver.begin_validation().unwrap();
    let buffer = replica.journal.lease_append_buffer().unwrap();
    replica
        .journal
        .prepare_replay(
            ticket,
            ReplayRequest {
                predecessor,
                limits: PipelineLimits {
                    max_operations: 8,
                    max_body_bytes: bytes,
                },
                request_id: RequestId::from_bytes([42; 16]),
            },
            buffer,
        )
        .unwrap()
}

pub(super) fn persist(controller: &mut Controller, replica: &mut Replica) -> Prefix {
    let (_, _, receipt) = admit(controller, replica, 1);
    let work = prepare(replica);
    finish(controller, replica, work);
    settle(replica, receipt);
    synchronize(controller, replica);
    replica.driver.normal().unwrap().snapshot().accepted
}

#[test]
fn owned_history_fetch_preserves_a_durable_source_beside_later_writes() {
    let (mut controller, io) = setup();
    let mut replica = replica(&mut controller, io, 0, 8192);
    let first = persist(&mut controller, &mut replica);
    let source = LogSource {
        voter: replica.config.identity.replica_node_id,
        generation: replica
            .driver
            .normal()
            .unwrap()
            .snapshot()
            .journal
            .generation,
        accepted: first,
    };
    let (_, _, receipt) = admit(&mut controller, &mut replica, 1);
    let work = prepare(&mut replica);
    finish(&mut controller, &mut replica, work);
    settle(&mut replica, receipt);
    let snapshot = replica.driver.normal().unwrap().snapshot();
    assert_eq!(snapshot.journal.durable, first.op);
    assert_eq!(snapshot.journal.written, OpNumber(2));
    let request = ozzy_replication::wire::FetchOps {
        scope: replica.driver.scope(),
        request_id: RequestId::from_bytes([42; 16]),
        source,
        predecessor: Prefix::GENESIS,
        max_operations: 8,
        max_body_bytes: 8192,
    };
    for _ in 0..2 {
        let buffer = replica.journal.lease_append_buffer().unwrap();
        let fetched = drive(
            &mut controller,
            replica.journal.fetch_history(request, buffer),
        )
        .expect("later writes must not hide the older durable source");
        assert_eq!(fetched.request(), request);
        assert_eq!(fetched.end(), first);
        assert_eq!(fetched.buffer().len(), 1);
        let operation = fetched.buffer().operations().next().unwrap();
        assert_eq!(operation.op_number, first.op.0);
        assert_eq!(operation.body, &[1; 16]);
    }
    assert!(!replica.journal.is_faulted());
    assert_eq!(replica.driver.normal().unwrap().snapshot(), snapshot);
    drive(&mut controller, replica.journal.shutdown()).unwrap();
}

#[test]
fn owned_replay_after_a_replay_reads_only_the_new_operation() {
    let (mut controller, io) = setup();
    let mut replica = replica(&mut controller, io, 0, 8192);
    let first = persist(&mut controller, &mut replica);
    let initial = capture(&mut replica, Prefix::GENESIS, 8192);
    let done = drive(&mut controller, initial.read());
    let result = replica.journal.complete_replay(done).unwrap();
    assert_eq!(result.end(), first);
    drop(result);

    let second = persist(&mut controller, &mut replica);
    let refresh = capture(&mut replica, first, 8192);
    let mut reads = Vec::new();
    let done = drive_except(&mut controller, refresh.read(), None, |operation| {
        if let Operation::Read { offset, length, .. } = operation {
            reads.push((*offset, *length));
        }
        Effect::Normal
    });
    let result = replica.journal.complete_replay(done).unwrap();
    assert_eq!(result.end(), second);
    // The segment header and the new operation's extent, nothing before it.
    let header = ozzy_journal_segment::SEGMENT_HEADER_BYTES;
    let [(0, header_read), (extent, _)] = reads[..] else {
        panic!("{reads:?}")
    };
    assert_eq!(header_read, header);
    assert!(extent > header as u64, "{reads:?}");
    drop(result);
    drive(&mut controller, replica.journal.shutdown()).unwrap();
}

/// The `index`th one-record append of the fixture producer, packed.
fn append_body(
    limits: ozzy_journal::operation::OperationLimits,
    index: u64,
    payload: &[u8],
) -> Vec<u8> {
    use ozzy_journal::operation::{
        Append, AppendBatch, AppendPackResult, AppendPackScratch, AppendRecord, OperationBody,
        encode_operation_body, pack_append_payload,
    };
    use ozzy_proto::{
        MessageId, Offset, OwnerEpoch, PartitionIncarnation, ProducerEpoch, ProducerId,
        ProducerSequence,
    };
    let append = OperationBody::Append(Append {
        batches: vec![AppendBatch {
            partition: PartitionIncarnation::from_bytes([11; 16]),
            owner_epoch: OwnerEpoch::INITIAL,
            producer_id: ProducerId::from_bytes([12; 16]),
            producer_epoch: ProducerEpoch::INITIAL,
            first_sequence: ProducerSequence::new(index),
            first_offset: Offset::new(index),
            append_timestamp_millis: 123,
            records: vec![AppendRecord {
                encoding: ozzy_proto::data::Encoding::Raw,
                message_id: MessageId::from_bytes(u128::from(index + 1).to_be_bytes()),
                parts: vec![payload].into(),
            }]
            .into(),
        }],
    });
    let mut packed = encode_operation_body(&append, limits).unwrap();
    let scratch = &mut AppendPackScratch::new(limits.max_payload_bytes);
    let result = pack_append_payload(&mut packed, limits, scratch).unwrap();
    assert!(matches!(result, AppendPackResult::Packed { .. }));
    packed
}

#[test]
fn owned_replay_of_the_last_operation_reads_only_its_extent() {
    let (mut controller, io) = setup();
    let mut replica = replica(&mut controller, io.clone(), 0, 8192);
    let mut backup = replica_at(&mut controller, io, 2, 8192);
    create_partition(&mut controller, &mut replica, &mut backup);
    // Bodies that LZ4 only halves, so the segment grows by about 2 KB each.
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    let mut body = || {
        let half: Vec<u8> = (0..2000)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed as u8
            })
            .collect();
        [half.as_slice(), half.as_slice()].concat()
    };
    let limits = replica.config.limits.operations;
    let mut previous = Prefix::GENESIS;
    let mut last = Prefix::GENESIS;
    for index in 0..5 {
        previous = last;
        let bytes = append_body(limits, index, &body());
        for copy in [&mut replica, &mut backup] {
            let (_, _, receipt) = admit_encoded(
                &mut controller,
                copy,
                [(OperationKind::Append, bytes.clone())],
            );
            let work = prepare(copy);
            finish(&mut controller, copy, work);
            settle(copy, receipt);
            synchronize(&mut controller, copy);
        }
        confirm(&mut replica, &backup);
        last = replica.driver.normal().unwrap().snapshot().accepted;
    }
    // A follower missed only the last operation, and no replay ran before.
    let replay = capture(&mut replica, previous, 8192);
    let mut read = 0;
    let done = drive_except(&mut controller, replay.read(), None, |operation| {
        if let Operation::Read { length, .. } = operation {
            read += length;
        }
        Effect::Normal
    });
    let result = replica.journal.complete_replay(done).unwrap();
    assert_eq!(result.end(), last);
    assert_eq!(result.buffer().len(), 1);
    let written = (replica.journal.journal.readable().unwrap())
        .writer()
        .written_position()
        .end_offset() as usize;
    // Its selector locates it: no scan of the segment before it.
    assert!(read < written / 4, "{read} of {written}");
    drop(result);
    drive(&mut controller, replica.journal.shutdown()).unwrap();
}

#[test]
fn owned_detached_replay_preserves_election_source_and_never_replaces_newer_cache() {
    let (mut controller, io) = setup();
    let mut replica = replica(&mut controller, io, 0, 8192);
    let first = persist(&mut controller, &mut replica);
    let source = LogSource {
        voter: replica.config.identity.replica_node_id,
        generation: JournalGeneration(1),
        accepted: first,
    };
    replica.journal.capture_history(source).unwrap();
    let old_read = capture(&mut replica, Prefix::GENESIS, 8192);
    let second = persist(&mut controller, &mut replica);
    let ticket = replica.driver.begin_validation().unwrap();
    let positions = drive(
        &mut controller,
        replica
            .journal
            .replication_positions(ticket, [first.op, second.op]),
    )
    .unwrap();
    assert_eq!(positions.positions, [Some(first), Some(second)]);
    let done = drive(&mut controller, old_read.read());
    let result = replica.journal.complete_replay(done).unwrap();
    assert_eq!(result.end(), first);
    assert_eq!(result.request().source, source);
    drop(result);
    let current = capture(&mut replica, first, 8192);
    let mut jobs = 0;
    let done = drive_except(&mut controller, current.read(), None, |_| {
        jobs += 1;
        Effect::Normal
    });
    let result = replica.journal.complete_replay(done).unwrap();
    assert_eq!(result.end(), second);
    // Selectors locate the run: a handle, its length, the header and one
    // span, not a load of the cached segment.
    assert!(jobs <= 4, "{jobs}");
    let old = drive(
        &mut controller,
        replica.journal.history_position(source, first.op),
    )
    .unwrap();
    assert_eq!(old.position, Some(first));
    drop(result);
    drive(&mut controller, replica.journal.shutdown()).unwrap();
}

#[test]
fn owned_replay_body_credit_reports_required_size_without_advancing_history() {
    let (mut controller, io) = setup();
    let mut replica = replica(&mut controller, io, 0, 8192);
    let end = persist(&mut controller, &mut replica);
    let work = capture(&mut replica, Prefix::GENESIS, 15);
    let done = drive(&mut controller, work.read());
    let result = replica.journal.complete_replay(done).unwrap();
    assert_eq!(result.end(), Prefix::GENESIS);
    assert_eq!(result.minimum_body_bytes(), Some(16));
    assert!(result.buffer().is_empty());
    drop(result);
    let work = capture(&mut replica, Prefix::GENESIS, 16);
    let done = drive(&mut controller, work.read());
    let result = replica.journal.complete_replay(done).unwrap();
    assert_eq!(result.end(), end);
    assert_eq!(result.minimum_body_bytes(), None);
    drop(result);
    drive(&mut controller, replica.journal.shutdown()).unwrap();
}

#[test]
fn owned_replay_cancellation_frees_its_slot_and_does_not_cancel_writes() {
    let (mut controller, io) = setup();
    let mut replica = replica(&mut controller, io, 0, 8192);
    let first = persist(&mut controller, &mut replica);
    let work = capture(&mut replica, Prefix::GENESIS, 8192);
    let ticket = replica.driver.begin_validation().unwrap();
    let arena = replica.journal.lease_append_buffer().unwrap();
    assert!(matches!(
        replica.journal.prepare_replay(
            ticket,
            ReplayRequest {
                predecessor: Prefix::GENESIS,
                limits: pipeline(),
                request_id: RequestId::from_bytes([43; 16]),
            },
            arena,
        ),
        Err(JournalError::AppendCapacity)
    ));
    let mut reading = Box::pin(work.read());
    assert!(poll(reading.as_mut()).is_pending());
    let held = controller.jobs()[0].0;
    drop(reading);
    assert!(!replica.journal.is_faulted());
    let (_, _, receipt) = admit(&mut controller, &mut replica, 1);
    let work = prepare(&mut replica);
    let done = drive_except(&mut controller, work.write(), Some(held), |_| {
        Effect::Normal
    });
    replica.journal.complete_write(done).unwrap();
    settle(&mut replica, receipt);
    controller.execute(held, Effect::Normal).unwrap();
    controller.deliver(held).unwrap();
    let work = capture(&mut replica, first, 8192);
    let done = drive(&mut controller, work.read());
    let result = replica.journal.complete_replay(done).unwrap();
    assert_eq!(result.end().op, OpNumber(2));
    drop(result);
    drive(&mut controller, replica.journal.shutdown()).unwrap();
}

#[test]
fn owned_replay_reserves_whole_chunk_and_waits_for_shared_capacity() {
    for (free, cancel) in [(0, false), (0, true), (32, false)] {
        let (mut controller, io) = setup();
        let mut replica = replica(&mut controller, io, 0, 8192);
        persist(&mut controller, &mut replica);
        let end = persist(&mut controller, &mut replica);
        let work = capture(&mut replica, Prefix::GENESIS, 32);
        let Some(memory) = replica.journal.arenas.memory().cloned() else {
            panic!("fixture binds a shared payload owner")
        };
        memory.trim_cache();
        let held = memory
            .try_lease(1024 * 1024 - memory.allocated_bytes() - free)
            .unwrap();
        let mut reading = Box::pin(work.read());
        let done = if free == 0 {
            loop {
                assert!(
                    poll(reading.as_mut()).is_pending(),
                    "allocation pressure waits"
                );
                let jobs = controller.jobs();
                if jobs.is_empty() {
                    break;
                }
                for (id, _) in jobs {
                    controller.execute(id, Effect::Normal).unwrap();
                    controller.deliver(id).unwrap();
                }
            }
            if cancel {
                drop(reading);
                let work = capture(&mut replica, Prefix::GENESIS, 32);
                reading = Box::pin(work.read());
            }
            drop(held);
            drive(&mut controller, reading)
        } else {
            let done = drive(&mut controller, reading);
            drop(held);
            done
        };
        let result = replica.journal.complete_replay(done).unwrap();
        assert_eq!(result.end(), end);
        assert_eq!(result.buffer().len(), 2);
        assert_eq!(result.buffer().body_bytes(), 32);
        assert!(!replica.journal.is_faulted());
        drop(result);
        drive(&mut controller, replica.journal.shutdown()).unwrap();
    }
}

#[test]
fn owned_replay_reads_a_sealed_segment_by_selectors_and_checks_the_predecessor() {
    let (mut controller, io) = setup();
    let mut replica = replica(&mut controller, io, 0, 8192);
    let first = persist(&mut controller, &mut replica);
    let work = replica.journal.begin_roll(8).unwrap();
    let done = drive(&mut controller, work.publish());
    replica.journal.complete_roll(done).unwrap();
    ready_spare(&mut controller, &mut replica.journal);
    let second = persist(&mut controller, &mut replica);
    // The sealed segment holds only `first`, and its end ends the run.
    let sealed = capture(&mut replica, Prefix::GENESIS, 8192);
    let mut read = 0;
    let done = drive_except(&mut controller, sealed.read(), None, |operation| {
        if let Operation::Read { length, .. } = operation {
            read += length;
        }
        Effect::Normal
    });
    let result = replica.journal.complete_replay(done).unwrap();
    assert_eq!(result.end(), first);
    assert!(read < 16384, "{read}");
    drop(result);
    let active = capture(&mut replica, first, 8192);
    let done = drive(&mut controller, active.read());
    let result = replica.journal.complete_replay(done).unwrap();
    assert_eq!(result.end(), second);
    drop(result);
    // A predecessor this log does not hold is the follower's divergence.
    let diverged = Prefix {
        op: first.op,
        digest: second.digest,
    };
    let replay = capture(&mut replica, diverged, 8192);
    let done = drive(&mut controller, replay.read());
    assert!(matches!(
        replica.journal.complete_replay(done),
        Err(JournalError::History(
            ozzy_journal_segment::HistoryError::Predecessor
        ))
    ));
    assert!(!replica.journal.is_faulted());
    drive(&mut controller, replica.journal.shutdown()).unwrap();
}

fn roll(controller: &mut Controller, replica: &mut Replica) {
    let work = replica.journal.begin_roll(8).unwrap();
    let done = drive(controller, work.publish());
    replica.journal.complete_roll(done).unwrap();
    ready_spare(controller, &mut replica.journal);
}

#[test]
fn owned_flow_positions_in_an_older_segment_load_its_index_once() {
    let (mut controller, io) = setup();
    let mut config = super::writeback::replica_config(0, 8192, 16);
    // Too small for the oldest segment's whole index of 5 barriers; a
    // window of its operations fits.
    config.reads.cached_index_bytes = 600;
    config.reads.cached_indexes = 1;
    let mut replica = super::writeback::open_replica(&mut controller, io, 0, config);
    let old: Vec<Prefix> = (0..5)
        .map(|_| persist(&mut controller, &mut replica))
        .collect();
    for _ in 0..2 {
        roll(&mut controller, &mut replica);
        persist(&mut controller, &mut replica);
    }
    let received = persist(&mut controller, &mut replica);
    // Once writes settle, a flow check asks for a follower's base in the
    // oldest segment and for what it received, again and again.
    let mut check = |controller: &mut Controller| {
        let ticket = replica.driver.begin_validation().unwrap();
        let (mut loads, mut read) = (0, 0);
        let positions = drive_except(
            controller,
            replica
                .journal
                .replication_positions(ticket, [old[1].op, received.op]),
            None,
            |operation| {
                match operation {
                    Operation::Open { path, .. }
                        if path
                            .parent()
                            .is_some_and(|parent| parent.ends_with("indexes")) =>
                    {
                        loads += 1;
                    }
                    Operation::Read { length, .. } => read += length,
                    _ => {}
                }
                Effect::Normal
            },
        )
        .unwrap();
        assert_eq!(positions.positions, [Some(old[1]), Some(received)]);
        (loads, read)
    };
    let (loads, first) = check(&mut controller);
    assert_eq!(loads, 1);
    for _ in 0..4 {
        let (loads, read) = check(&mut controller);
        assert_eq!(loads, 0, "each check used to load the index again");
        assert!(read < first / 2, "{read} of {first}");
    }
    drive(&mut controller, replica.journal.shutdown()).unwrap();
}
