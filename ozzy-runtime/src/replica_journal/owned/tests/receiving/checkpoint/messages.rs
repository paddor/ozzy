use super::*;
use crate::replica_actor::{RecoveryActor, RecoveryTiming, ScheduledRecovery};
use omq_tokio::Message;
use ozzy_proto::LinkSessionId;
use ozzy_replication::wire::{
    self, CheckpointMessage, PeerBinding, RecoveryMessage, ReplicaMessage, WireLimits,
};

/// Payload memory of the recovering copy's shard.
const MEMORY: usize = 32768;

fn turn(actor: &mut ScheduledRecovery, now: Duration) -> Vec<Message> {
    let mut output = Vec::new();
    actor
        .poll_progress(
            &mut Context::from_waker(Waker::noop()),
            now,
            |_, message| {
                output.push(message);
                Ok(())
            },
        )
        .unwrap();
    output
}

fn packet(
    sender: NodeId,
    encoded: wire::ControlEncoding,
    metadata: &[u8],
    bytes: bytes::Bytes,
) -> Message {
    Message::multipart([
        bytes::Bytes::copy_from_slice(sender.as_bytes()),
        bytes::Bytes::copy_from_slice(&encoded.header),
        bytes::Bytes::copy_from_slice(&metadata[..encoded.metadata_bytes]),
        bytes,
    ])
}

fn chunk(
    request: wire::CheckpointRequest,
    bytes: bytes::Bytes,
    session: LinkSessionId,
    limits: WireLimits,
) -> Message {
    let mut metadata = [0; 1024];
    let encoded = wire::encode_checkpoint(
        request.source.voter,
        session,
        CheckpointMessage::Chunk {
            request,
            bytes: &bytes,
        },
        &mut metadata,
        limits,
    )
    .unwrap();
    packet(request.source.voter, encoded, &metadata, bytes)
}

/// A copy that heard which state it recovers, and its donors.
struct Attempt {
    controller: Controller,
    primary: Replica,
    backup: Replica,
    actor: ScheduledRecovery,
    pin: PinnedRecovery,
    memory: crate::memory::Owner,
    session: LinkSessionId,
    limits: WireLimits,
}

/// What the copy asked its donors for.
#[derive(Debug, Default)]
struct Asked {
    range: Option<wire::CheckpointRequest>,
    operations: bool,
    /// The attempt that asked which state it recovers.
    nonce: Option<RequestId>,
}

impl Attempt {
    /// Let the copy act at `now` until it waits for its donors or for time.
    fn act(&mut self, now: Duration) -> Asked {
        let copy = PeerBinding::new(
            self.primary.config.configuration.configuration(),
            NodeId::from_bytes([2; 16]),
            self.session,
        )
        .unwrap();
        let mut asked = Asked::default();
        let mut idle = 0;
        while idle < 2 {
            idle += 1;
            for message in turn(&mut self.actor, now) {
                idle = 0;
                let frames = std::array::from_fn::<_, 3, _>(|i| message.part_slice(i + 1).unwrap());
                match wire::decode(&frames, copy, self.limits).unwrap() {
                    ReplicaMessage::Checkpoint(CheckpointMessage::Request(request)) => {
                        asked.range = Some(request);
                    }
                    ReplicaMessage::FetchOps(_) => asked.operations = true,
                    ReplicaMessage::Recovery(RecoveryMessage::Request(request)) => {
                        asked.nonce = Some(request.nonce);
                    }
                    _ => {}
                }
            }
            for (id, _) in self.controller.jobs() {
                idle = 0;
                self.controller.execute(id, Effect::Normal).unwrap();
                self.controller.deliver(id).unwrap();
            }
            if self.actor.status().disk_pending {
                idle = 0;
            }
        }
        asked
    }

    /// The primary tells the copy of the next view.
    fn announce_next_view(&mut self, now: Duration) {
        let scope = self.pin.response().scope;
        let next = Scope {
            view: scope.view + 1,
            ..scope
        };
        let mut metadata = [0; 1024];
        let encoded = wire::encode_control(
            primary_node(),
            self.session,
            wire::Control::StartViewChange(ozzy_replication::StartViewChange { scope: next }),
            &mut metadata,
        )
        .unwrap();
        let message = packet(primary_node(), encoded, &metadata, bytes::Bytes::new());
        self.actor.receive(&message, now).unwrap();
    }

    /// Bring the copy the range it asked for.
    fn serve(&mut self, request: wire::CheckpointRequest, now: Duration) {
        assert_eq!(request.nonce, self.pin.response().nonce);
        let work = self
            .primary
            .journal
            .prepare_checkpoint_read(self.pin, request, usize::MAX)
            .unwrap();
        let done = drive(&mut self.controller, work.read());
        let read = self.primary.journal.complete_checkpoint_read(done).unwrap();
        let answer = chunk(request, read.bytes, self.session, self.limits);
        self.actor.receive(&answer, now).unwrap();
    }

    /// Take all memory that is left but for `room` bytes.
    fn hold_all_but(&self, room: usize) -> crate::memory::Buffer {
        self.memory.trim_cache();
        let free = MEMORY - self.memory.allocated_bytes();
        self.memory.try_lease(free - room).unwrap()
    }

    fn close(mut self) {
        drive(&mut self.controller, self.actor.shutdown()).unwrap();
        self.memory.trim_cache();
        assert_eq!(self.memory.allocated_bytes(), 0);
        self.primary.journal.release_recovery(self.pin).unwrap();
        drive(&mut self.controller, self.primary.journal.shutdown()).unwrap();
        drive(&mut self.controller, self.backup.journal.shutdown()).unwrap();
    }
}

#[test]
fn checkpoint_chunks_ignore_reordered_duplicates_and_old_link_sessions() {
    let mut attempt = attempt();
    transfer(&mut attempt);
    attempt.close();
}

/// Neither beginning nor the image finds memory, for longer than an attempt
/// waits for its donors. The copy keeps its attempt and goes on once there is.
#[test]
fn a_copy_waits_for_memory_to_begin_and_to_take_the_image() {
    const LONG: Duration = Duration::from_secs(20);
    let mut attempt = attempt();
    let mut now = Duration::ZERO;
    let held = attempt.hold_all_but(0);
    while now < LONG {
        assert_eq!(attempt.act(now).range, None);
        now = attempt.actor.next_deadline(now).unwrap();
    }
    drop(held);
    let mut asked = attempt.act(now);
    assert!(asked.range.is_some(), "the copy never began");

    // Leave room for one chunk, which is less than the image takes.
    let held = attempt.hold_all_but(64);
    let mut refused = 0;
    let end = now + LONG;
    while now < end {
        if let Some(request) = asked.range {
            assert!(request.offset <= 64, "the image took memory");
            refused += usize::from(request.offset == 64);
            attempt.serve(request, now);
        }
        asked = attempt.act(now);
        if asked.range.is_none() {
            now = attempt.actor.next_deadline(now).unwrap();
        }
    }
    assert!(refused > 10, "the copy asked {refused} times");
    drop(held);
    while !asked.operations {
        if let Some(request) = asked.range {
            attempt.serve(request, now);
        }
        asked = attempt.act(now);
        if asked.range.is_none() && !asked.operations {
            now = attempt.actor.next_deadline(now).unwrap();
        }
        assert!(now < end + LONG, "the transfer stopped");
    }
    attempt.close();
}

/// A copy that waits for memory hears of a later view, before its journal
/// began the attempt and after. It gives the attempt up and asks anew.
#[test]
fn a_later_view_ends_an_attempt_that_waits_for_memory() {
    let now = Duration::ZERO;
    for begun in [false, true] {
        let mut attempt = attempt();
        let held = if begun {
            let first = attempt.act(now).range.unwrap();
            let held = attempt.hold_all_but(64);
            attempt.serve(first, now);
            let header = attempt.act(now).range.unwrap();
            attempt.serve(header, now);
            held
        } else {
            attempt.hold_all_but(0)
        };
        assert_eq!(attempt.act(now).range, None);
        attempt.announce_next_view(now);
        let nonce = attempt.act(now).nonce;
        assert!(nonce.is_some_and(|nonce| nonce != attempt.pin.response().nonce));
        drop(held);
        attempt.close();
    }
}

fn attempt() -> Attempt {
    let (mut controller, io) = setup();
    let (mut primary, mut backup) = donors(&mut controller, &io);
    let (mut receiver, startup) = drive(
        &mut controller,
        RecoveringJournal::start(
            receiver_config(),
            io,
            generations(820),
            RecoveryOpen::FormatNew {
                segment_capacity: 32768,
            },
        ),
    )
    .unwrap();
    let memory = payload_owner(MEMORY);
    receiver.bind_append_memory(&memory).unwrap();
    let local = startup.local();
    let configuration = startup.configuration();
    let mut config = crate::replica_journal::owned::tests::shard::actors::actor_config();
    config.transfer.max_body_bytes = 64;
    let session = config.sessions[0];
    let limits = WireLimits::for_transfer(config.transfer.max_operations, 64).unwrap();
    let journal =
        ShardRecoveringJournal::from_owned(receiver, ShardJournalConfig::default(), || 123)
            .unwrap();
    let mut actor = ScheduledRecovery::new(
        RecoveryActor::new(journal, startup, config, RecoveryTiming::default()).unwrap(),
    );
    actor.bind_receive_owner(&memory).unwrap();
    let mut pin = None;
    for message in turn(&mut actor, Duration::ZERO) {
        let frames = std::array::from_fn::<_, 3, _>(|i| message.part_slice(i + 1).unwrap());
        let binding = PeerBinding::new(configuration, local, session).unwrap();
        let ReplicaMessage::Recovery(RecoveryMessage::Request(request)) =
            wire::decode(&frames, binding, limits).unwrap()
        else {
            panic!("recovery request")
        };
        let donor = if message.part_slice(0).unwrap()
            == primary.config.identity.replica_node_id.as_bytes()
        {
            &mut primary
        } else {
            &mut backup
        };
        let mut response = donor
            .driver
            .normal()
            .unwrap()
            .recovery_response(request.nonce)
            .unwrap();
        if donor.config.identity.replica_node_id == primary_node() {
            let captured =
                drive(&mut controller, donor.journal.pin_recovery(local, response)).unwrap();
            response = captured.response();
            pin = Some(captured);
        }
        let mut metadata = [0; 1024];
        let encoded = wire::encode_recovery_state(
            donor.config.identity.replica_node_id,
            session,
            wire::RecoveryState {
                request_id: request.request_id,
                response,
            },
            &mut metadata,
            limits,
        )
        .unwrap();
        actor
            .receive(
                &packet(
                    donor.config.identity.replica_node_id,
                    encoded,
                    &metadata,
                    bytes::Bytes::new(),
                ),
                Duration::ZERO,
            )
            .unwrap();
    }
    Attempt {
        controller,
        primary,
        backup,
        actor,
        pin: pin.unwrap(),
        memory,
        session,
        limits,
    }
}

fn primary_node() -> NodeId {
    NodeId::from_bytes([1; 16])
}

fn transfer(attempt: &mut Attempt) {
    let Attempt {
        controller,
        primary,
        actor,
        pin,
        memory,
        session,
        limits,
        ..
    } = attempt;
    let (session, limits) = (*session, *limits);
    let mut previous = None;
    let mut received = 0;
    let mut current_session = session;
    for _ in 0..10000 {
        turn(actor, Duration::ZERO);
        for (id, _) in controller.jobs() {
            controller.execute(id, Effect::Normal).unwrap();
            controller.deliver(id).unwrap();
        }
        let Some(request) = actor.checkpoint_receive_demand() else {
            if received > 1 && !actor.receive_has_work() {
                return;
            }
            continue;
        };
        if let Some(old) = &previous {
            actor.receive(old, Duration::ZERO).unwrap();
        }
        if received == 1 {
            current_session = LinkSessionId::from_bytes([91; 16]);
            actor
                .replace_session(
                    request.source.voter,
                    session,
                    current_session,
                    Duration::ZERO,
                )
                .unwrap();
        }
        let work = primary
            .journal
            .prepare_checkpoint_read(*pin, request, usize::MAX)
            .unwrap();
        let done = drive(controller, work.read());
        let bytes = primary
            .journal
            .complete_checkpoint_read(done)
            .unwrap()
            .bytes;
        let original = chunk(request, bytes.clone(), current_session, limits);
        let future = chunk(
            wire::CheckpointRequest {
                offset: request.offset + 1,
                ..request
            },
            bytes.clone(),
            current_session,
            limits,
        );
        actor.receive(&future, Duration::ZERO).unwrap();
        assert_eq!(actor.checkpoint_receive_demand(), Some(request));
        let wrong = chunk(
            request,
            bytes.clone(),
            if received == 0 {
                LinkSessionId::from_bytes([92; 16])
            } else {
                session
            },
            limits,
        );
        actor.receive(&wrong, Duration::ZERO).unwrap();
        assert_eq!(actor.checkpoint_receive_demand(), Some(request));
        if received == 0 {
            let held = memory.try_lease(MEMORY - memory.allocated_bytes()).unwrap();
            actor.receive(&original, Duration::ZERO).unwrap();
            assert_eq!(actor.checkpoint_receive_demand(), Some(request));
            drop(held);
            memory.trim_cache();
        }
        actor.receive(&original, Duration::ZERO).unwrap();
        let charged = memory.allocated_bytes();
        actor.receive(&original, Duration::ZERO).unwrap();
        assert_eq!(memory.allocated_bytes(), charged);
        previous = Some(original);
        received += 1;
    }
    panic!("checkpoint transfer did not finish");
}
