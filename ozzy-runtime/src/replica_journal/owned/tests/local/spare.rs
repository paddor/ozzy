use super::*;
use crate::replica_actor::{LocalActor, LocalActorConfig, ProposalOutcome};

/// A partition whose active segment is full while no spare is known, as after
/// a cleanup that may have replaced it.
fn at_a_segments_end(controller: &mut Controller, io: Local) -> LocalActor {
    let formatted = OwnedJournal::format_local(local_config(), io, JournalGeneration(1), 32768);
    let (mut journal, mut driver) = drive(controller, formatted).unwrap();
    initialize(controller, &mut journal, &mut driver);
    retention::roll(controller, &mut journal);
    // One operation per 4 KiB group, seven groups per 32 KiB segment.
    for sequence in 0..7 {
        let buffer = append(&journal, 12, sequence);
        commit(controller, &mut journal, &mut driver, buffer);
    }
    assert!(!journal.space.spare.ready());
    LocalActor::new(journal, driver, LocalActorConfig::default(), || 777).unwrap()
}

/// A record at the end of a segment waits for the next segment's space while
/// that is allocated. Only a device without room makes the partition refuse it.
#[test]
fn a_record_waits_for_the_next_segment_and_not_for_a_full_device() {
    for full in [false, true] {
        let (mut controller, io) = setup();
        let mut actor = at_a_segments_end(&mut controller, io);
        if full {
            controller.limit_space(Some(controller.image().used_space()));
        }
        let mut buffer = actor.lease_proposal_buffer().unwrap();
        buffer.prepare_append(request(12, 7, 1)).unwrap();
        let mut submitter = actor.take_submitter().unwrap();
        let mut reply = std::pin::pin!(submitter.try_submit(buffer).unwrap());
        for _ in 0..100 {
            actor::pump(&mut actor);
            assert!(
                poll(reply.as_mut()).is_pending(),
                "answered before the allocation ended"
            );
        }
        assert_ne!(controller.jobs(), []);

        let outcome = 'answered: {
            for _ in 0..1000 {
                for (id, _) in controller.jobs() {
                    controller.execute(id, Effect::Normal).unwrap();
                    controller.deliver(id).unwrap();
                }
                actor::pump(&mut actor);
                if let Poll::Ready(reply) = poll(reply.as_mut()) {
                    break 'answered reply.unwrap().outcome;
                }
            }
            panic!("no answer");
        };
        match outcome {
            ProposalOutcome::Committed { .. } => assert!(!full),
            ProposalOutcome::Invalid(JournalError::RollCapacity) => assert!(full),
            other => panic!("{other:?}"),
        }
        actor::close(&mut controller, actor);
    }
}
