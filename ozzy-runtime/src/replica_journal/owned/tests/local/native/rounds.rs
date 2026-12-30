//! Rounds over the slots of an intake that take more than one poll.

use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

const APPENDS: u8 = 4;

#[derive(Default)]
struct Woken(AtomicBool);

impl std::task::Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// One round of a partition's visit. Whether the visit goes on.
fn round(
    actor: &mut crate::replica_actor::LocalActor,
    intake: &mut NativeIntake,
    output: &mut Vec<Message>,
) -> bool {
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let mut cx = Context::from_waker(&waker);
    pump(actor);
    let hint = actor.authority_hint();
    let send = |_: &mut Context<'_>, message| {
        output.push(message);
        Ok(())
    };
    let changed = intake.poll_progress(&mut cx, hint, |_| Some(link(70, 80)), send);
    changed.unwrap() || woken.0.load(Ordering::Relaxed)
}

#[test]
fn a_confirmation_of_a_slot_the_round_passed_needs_no_other_event() {
    for passed in 0..=APPENDS {
        let (mut controller, io) = setup();
        let mut actor = actor(&mut controller, io, 1);
        let hint = actor.authority_hint();
        let config = NativeIntakeConfig {
            local: hint.primary,
            group: actor.group(),
            partition: partition(),
            policy: Policy::LocalDurable,
            clients: 1,
            writers: 1,
            limits: limits(),
            reserve_dedup_results: false,
            requests_per_writer: usize::from(APPENDS),
            progress_requests: 0,
            progress_batch: 1,
            turn_slots: 1,
        };
        let count = config.required_buffers().unwrap();
        let arenas = NativeArenas::new(actor.reserve_proposal_arenas(count).unwrap());
        let mut intake =
            NativeIntake::new(config, actor.take_submitter().unwrap(), arenas).unwrap();
        let mut output = Vec::new();
        let request = open(hint.authority, link(70, 80), Mode::Resume, None, 42);
        intake.receive(&request, link(70, 80), hint).unwrap();
        settle(&mut controller, &mut actor, &mut intake, &mut output);
        output.clear();

        // The first append goes to the device alone, the others behind it.
        let mut first = Vec::new();
        for sequence in 0..u64::from(APPENDS) {
            let request = append(hint.authority, link(70, 80), 40, sequence, 1);
            let received = intake.receive(&request, link(70, 80), hint).unwrap();
            assert_eq!(received, NativeReceive::Accepted);
            while round(&mut actor, &mut intake, &mut output) {}
            if sequence == 0 {
                first = controller.jobs();
            }
        }
        assert_eq!(output.len(), 0, "nothing is durable yet");
        // The next round has passed some slots when the first append is
        // durable. The others stay unconfirmed.
        for _ in 0..passed {
            round(&mut actor, &mut intake, &mut output);
        }
        for (id, _) in first {
            controller.execute(id, Effect::Normal).unwrap();
            controller.deliver(id).unwrap();
        }
        while round(&mut actor, &mut intake, &mut output) {}
        assert_eq!(output.len(), 1, "with {passed} slots passed");
        settle(&mut controller, &mut actor, &mut intake, &mut output);
        assert_eq!(output.len(), usize::from(APPENDS));
        drop(intake);
        close(&mut controller, actor);
    }
}
