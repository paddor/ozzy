use super::*;
use ozzy_proto::nack::{self, RetryClass};

fn request(
    link: Link,
    authority: Authority,
    producer: u8,
    id: u8,
    partition: PartitionIncarnation,
) -> Message {
    request_epoch(link, authority, producer, id, partition, None)
}

fn request_epoch(
    link: Link,
    authority: Authority,
    producer: u8,
    id: u8,
    partition: PartitionIncarnation,
    expected_epoch: Option<u64>,
) -> Message {
    let mut metadata = Vec::with_capacity(256);
    let header = producer::encode_open(
        envelope(Opcode::OpenProducer, link, id),
        Open {
            authority,
            partition,
            producer: ProducerId::from_bytes([producer; 16]),
            mode: Mode::Resume,
            expected_epoch,
            operation: OperationId::from_bytes([id; 16]),
        },
        &mut metadata,
        limits().envelope,
    )
    .unwrap();
    crate::native_frames::message(
        link.binding.peer.as_bytes(),
        header,
        &metadata,
        Bytes::new(),
    )
}

fn rejected(output: &mut Vec<Message>, code: u16, retry: RetryClass) {
    assert_eq!(output.len(), 1);
    let message = output.pop().unwrap();
    let decoded = nack::decode(packet(&message), limits().envelope).unwrap();
    assert_eq!(decoded.code, code);
    assert_eq!(decoded.retry, retry);
}

#[test]
fn resume_discards_old_unadmitted_frames_before_capturing_next_sequence() {
    let (mut controller, io) = setup();
    let mut actor = actor(&mut controller, io, 1);
    let mut intake = intake_access(&mut actor, (2, 2), partition());
    let hint = actor.authority_hint();
    let old = link(70, 80);
    let replacement = link(71, 81);
    let mut output = Vec::new();
    assert_eq!(
        intake
            .receive(
                &open(hint.authority, old, Mode::Create, None, 41),
                old,
                hint
            )
            .unwrap(),
        NativeReceive::Accepted
    );
    settle(&mut controller, &mut actor, &mut intake, &mut output);
    output.clear();
    let before = actor.snapshot().accepted;
    assert_eq!(
        intake
            .receive(&append(hint.authority, old, 40, 0, 1), old, hint)
            .unwrap(),
        NativeReceive::Accepted
    );
    assert_eq!(
        intake
            .receive(
                &open(hint.authority, replacement, Mode::Resume, None, 42),
                replacement,
                hint
            )
            .unwrap(),
        NativeReceive::Accepted
    );
    settle(&mut controller, &mut actor, &mut intake, &mut output);
    assert_eq!(actor.snapshot().accepted, before);
    let opened = output
        .iter()
        .find_map(|message| producer::decode_opened(packet(message), limits().envelope).ok())
        .unwrap();
    assert_eq!(opened.next_sequence, 0);
    output.clear();
    assert_eq!(
        intake
            .receive(&append(hint.authority, old, 40, 0, 1), old, hint)
            .unwrap(),
        NativeReceive::Accepted
    );
    settle(&mut controller, &mut actor, &mut intake, &mut output);
    rejected(&mut output, nack::code::UNAUTHORIZED, RetryClass::Permanent);
    drop(intake);
    close(&mut controller, actor);
}

#[test]
fn full_proposal_queue_keeps_request_for_shard_retry() {
    let (mut controller, io) = setup();
    let mut actor = actor(&mut controller, io, 1);
    let memory = crate::memory::Domain::new(None, 1024)
        .unwrap()
        .owner(crate::memory::Limits {
            bytes: 1024,
            buffers: 16,
            cache_bytes: 0,
        })
        .unwrap();
    let mut intake =
        intake_access_reserved(&mut actor, (1, 5), partition(), Some((&memory, &memory)));
    let link = link(70, 80);
    let hint = actor.authority_hint();
    // An idle partition holds no arena, and each request makes one.
    assert_eq!((intake.made_slots(), memory.allocated_bytes()), (0, 0));
    for writer in 40..44 {
        assert_eq!(
            intake
                .receive(
                    &request(link, hint.authority, writer, writer, partition()),
                    link,
                    hint
                )
                .unwrap(),
            NativeReceive::Accepted
        );
    }
    assert_eq!(intake.made_slots(), 4);
    let held = request(link, hint.authority, 44, 44, partition());
    let admitted_bytes = memory.allocated_bytes();
    assert_eq!(
        intake.receive(&held, link, hint).unwrap(),
        NativeReceive::Busy
    );
    memory.trim_cache();
    assert_eq!(memory.allocated_bytes(), admitted_bytes);
    let mut output = Vec::new();
    settle(&mut controller, &mut actor, &mut intake, &mut output);
    assert_eq!(output.len(), 4);
    assert_eq!(
        intake.receive(&held, link, hint).unwrap(),
        NativeReceive::Accepted
    );
    settle(&mut controller, &mut actor, &mut intake, &mut output);
    assert_eq!(output.len(), 5);
    drop(intake);
    close(&mut controller, actor);
}

#[test]
fn idle_writer_arenas_reuse_live_sessions_without_losing_retry_history() {
    let (mut controller, io) = setup();
    let mut actor = actor(&mut controller, io, 1);
    let mut intake = intake_access(&mut actor, (1, 1), partition());
    let link = link(70, 80);
    let hint = actor.authority_hint();
    let mut output = Vec::new();
    let invalid = open(hint.authority, link, Mode::Fence, Some(99), 42);
    intake.receive(&invalid, link, hint).unwrap();
    settle(&mut controller, &mut actor, &mut intake, &mut output);
    rejected(&mut output, nack::code::FENCED, RetryClass::Permanent);
    assert_eq!(actor.snapshot().applied.op.0, 3);
    for (writer, id, sequence) in [(50, 51, 0), (60, 61, 0), (50, 52, 1)] {
        let opening = request_epoch(
            link,
            hint.authority,
            writer,
            id,
            partition(),
            (sequence != 0).then_some(1),
        );
        assert_eq!(
            intake.receive(&opening, link, hint).unwrap(),
            NativeReceive::Accepted
        );
        settle(&mut controller, &mut actor, &mut intake, &mut output);
        assert_eq!(output.len(), 1);
        let message = output.pop().unwrap();
        let decoded = packet(&message);
        assert_eq!(
            decoded.envelope.opcode,
            Opcode::ProducerOpened,
            "writer {writer}: {:?}",
            nack::decode(decoded, limits().envelope),
        );
        let opened = producer::decode_opened(decoded, limits().envelope).unwrap();
        assert_eq!(opened.producer, ProducerId::from_bytes([writer; 16]));
        assert_eq!(opened.epoch, 1);
        assert_eq!(opened.next_sequence, sequence);
        let retry = append(hint.authority, link, writer, 0, 1);
        assert_eq!(
            intake.receive(&retry, link, hint).unwrap(),
            NativeReceive::Accepted
        );
        settle(&mut controller, &mut actor, &mut intake, &mut output);
        assert_eq!(output.len(), 1);
        let message = output.pop().unwrap();
        let confirmed =
            append::stream::decode_confirmed(packet(&message), limits().envelope).unwrap();
        assert_eq!(confirmed.key.first_sequence, 0);
        assert_eq!(confirmed.first_offset, u64::from(writer == 60));
    }
    drop(intake);
    close(&mut controller, actor);
}

#[test]
#[expect(clippy::too_many_lines, reason = "one linear scenario")]
fn clients_keep_writer_capacity_and_old_io_ownership_separate() {
    let (mut controller, io) = setup();
    let mut actor = actor(&mut controller, io, 1);
    let mut intake = intake_access(&mut actor, (1, 1), partition());
    let hint = actor.authority_hint();
    let old = link(70, 80);
    let current = link(70, 90);
    let mut output = Vec::new();
    let untrusted = request(link(71, 81), hint.authority, 50, 51, partition());
    let mut unauthorized = link(71, 81);
    unauthorized.binding.kind = Kind::Broker;
    assert_eq!(
        intake.receive(&untrusted, unauthorized, hint).unwrap(),
        NativeReceive::Ignored
    );
    let mut consumer = old;
    consumer.remote.roles = handshake::CONSUMER;
    let denied = request(consumer, hint.authority, 50, 51, partition());
    assert_eq!(
        intake.receive(&denied, consumer, hint).unwrap(),
        NativeReceive::Accepted
    );
    for _ in 0..10 {
        progress(&mut actor, &mut intake, None, &mut output, false);
    }
    rejected(&mut output, nack::code::UNAUTHORIZED, RetryClass::Permanent);
    let wrong = request(
        old,
        hint.authority,
        50,
        51,
        PartitionIncarnation::from_bytes([99; 16]),
    );
    assert_eq!(
        intake.receive(&wrong, old, hint).unwrap(),
        NativeReceive::Accepted
    );
    for _ in 0..10 {
        progress(&mut actor, &mut intake, None, &mut output, false);
    }
    rejected(&mut output, nack::code::UNAUTHORIZED, RetryClass::Permanent);
    assert_eq!(
        actor.snapshot().accepted.op.0,
        3,
        "invalid opening mutated history"
    );
    let first = request(old, hint.authority, 40, 42, partition());
    assert_eq!(
        intake.receive(&first, old, hint).unwrap(),
        NativeReceive::Accepted
    );
    for _ in 0..100 {
        progress(&mut actor, &mut intake, None, &mut output, false);
    }
    assert_eq!(output.len(), 0);
    assert_ne!(controller.jobs().len(), 0);
    let blocked_append = append(hint.authority, old, 50, 0, 1);
    assert_eq!(
        intake.receive(&blocked_append, old, hint).unwrap(),
        NativeReceive::Busy
    );
    // Capacity failure has its own control slot while the first writer owns I/O.
    let second = request(old, hint.authority, 50, 52, partition());
    assert_eq!(
        intake.receive(&second, old, hint).unwrap(),
        NativeReceive::Accepted
    );
    for _ in 0..10 {
        progress(&mut actor, &mut intake, None, &mut output, false);
    }
    rejected(&mut output, nack::code::CAPACITY, RetryClass::AfterBackoff);
    let second = request(current, hint.authority, 50, 53, partition());
    assert_eq!(
        intake.receive(&second, current, hint).unwrap(),
        NativeReceive::Accepted
    );
    for _ in 0..10 {
        progress(&mut actor, &mut intake, Some(current), &mut output, false);
    }
    rejected(&mut output, nack::code::CAPACITY, RetryClass::AfterBackoff);
    // A new session cannot reclaim the old writer's executing arena early.
    for _ in 0..10000 {
        progress(&mut actor, &mut intake, Some(current), &mut output, false);
        for (id, _) in controller.jobs() {
            controller.execute(id, Effect::Normal).unwrap();
            controller.deliver(id).unwrap();
        }
        if !intake.has_work() {
            break;
        }
    }
    assert!(!intake.has_work());
    assert!(
        output.is_empty(),
        "old session received a completed opening"
    );
    assert_eq!(actor.snapshot().applied.op.0, 4);
    assert_eq!(
        intake
            .receive(&first, current, actor.authority_hint())
            .unwrap(),
        NativeReceive::Ignored
    );
    assert_eq!(
        intake
            .receive(&second, current, actor.authority_hint())
            .unwrap(),
        NativeReceive::Accepted
    );
    for _ in 0..10000 {
        progress(&mut actor, &mut intake, Some(current), &mut output, false);
        for (id, _) in controller.jobs() {
            controller.execute(id, Effect::Normal).unwrap();
            controller.deliver(id).unwrap();
        }
        if !intake.has_work() {
            break;
        }
    }
    assert!(!intake.has_work());
    assert_eq!(output.len(), 1);
    let message = output.pop().unwrap();
    assert_eq!(
        packet(&message).envelope.session,
        Some(current.binding.session)
    );
    let opened = producer::decode_opened(packet(&message), limits().envelope).unwrap();
    assert_eq!(opened.producer, ProducerId::from_bytes([50; 16]));
    assert_eq!(opened.epoch, 1);
    assert_eq!(opened.next_sequence, 0);
    assert_eq!(opened.policy, Policy::LocalDurable);
    assert_eq!(actor.snapshot().applied.op.0, 5);
    drop(intake);
    close(&mut controller, actor);
}

struct Wakes(std::sync::atomic::AtomicUsize);

impl std::task::Wake for Wakes {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

#[test]
fn intake_without_work_leaves_its_scheduler_asleep() {
    let (mut controller, io) = setup();
    let mut actor = actor(&mut controller, io, 1);
    // Six slots, scanned with the two-slot turn bound of this fixture.
    let mut intake = intake_access(&mut actor, (2, 2), partition());
    let counted = std::sync::Arc::new(Wakes(std::sync::atomic::AtomicUsize::new(0)));
    let waker = Waker::from(counted.clone());
    let hint = actor.authority_hint();
    let poll = |intake: &mut NativeIntake, output: &mut Vec<Message>| {
        intake
            .poll_progress(
                &mut Context::from_waker(&waker),
                hint,
                |_| Some(link(70, 80)),
                |_, message| {
                    output.push(message);
                    Ok(())
                },
            )
            .unwrap()
    };
    let mut output = Vec::new();
    for _ in 0..100 {
        assert!(!poll(&mut intake, &mut output));
    }
    assert_eq!(
        counted.0.load(std::sync::atomic::Ordering::Relaxed),
        0,
        "an intake without requests asked for another turn"
    );
    assert_eq!(output.len(), 0);
    // A request in the last writer slot is found by the next call.
    for writer in [50, 60] {
        let opening = request(
            link(70, 80),
            hint.authority,
            writer,
            writer + 1,
            partition(),
        );
        assert_eq!(
            intake.receive(&opening, link(70, 80), hint).unwrap(),
            NativeReceive::Accepted
        );
    }
    for _ in 0..100 {
        pump(&mut actor);
        for (id, _) in controller.jobs() {
            controller.execute(id, Effect::Normal).unwrap();
            controller.deliver(id).unwrap();
        }
    }
    assert!(poll(&mut intake, &mut output));
    assert_eq!(output.len(), 2, "one call reaches both completed requests");
}

/// The links are looked at when they changed, and until everything that closed
/// clients held is free.
#[test]
fn closed_clients_give_their_places_back_once_their_requests_finished() {
    let (mut controller, io) = setup();
    let mut actor = actor(&mut controller, io, 1);
    let mut intake = intake_access(&mut actor, (1, 2), partition());
    let hint = actor.authority_hint();
    let (first, second) = (link(70, 80), link(71, 81));
    let open = |intake: &mut NativeIntake, client: Link, writer| {
        let opening = request(client, hint.authority, writer, writer + 1, partition());
        intake.receive(&opening, client, hint).unwrap() == NativeReceive::Accepted
    };
    assert!(open(&mut intake, first, 50));
    intake.release_closed(1, |_| None);
    assert!(
        !open(&mut intake, second, 60),
        "one still works for the first"
    );
    let mut output = Vec::new();
    settle(&mut controller, &mut actor, &mut intake, &mut output);
    // Still the same links as before.
    intake.release_closed(1, |_| None);
    assert!(open(&mut intake, second, 60));
    intake.release_closed(2, |_| Some(second));
    intake.release_closed(2, |peer| panic!("looked for {peer:?} again"));
    assert!(!open(&mut intake, first, 50));
    settle(&mut controller, &mut actor, &mut intake, &mut output);
    intake.release_closed(3, |_| None);
    assert_eq!(output.len(), 2);
    drop(intake);
    close(&mut controller, actor);
}
