//! A voter that fell behind what its primary retained asks that primary for
//! its checkpoint. The tests speak for the voter, which does not run, on its
//! link to a running primary.

use super::super::super::super::proposal::request as append;
use super::super::donors::request_from;
use super::retired_base::{create, oldest_segment};
use super::*;
use crate::transport::Frames;
use ozzy_proto::RequestId;
use ozzy_replication::recovery::{CheckpointAnchor, RecoveryResponse};
use ozzy_replication::wire::{
    self, CheckpointMessage, CheckpointRequest, Control, ControlEncoding, FetchOps,
    RecoveryMessage, RecoveryRequest, ReplicaMessage, WireLimits,
};
use ozzy_replication::{LogSource, PrepareOk};

mod repeats;

/// Turns in which a primary answers what it answers at all.
const TURNS: u32 = 500;

/// Bytes of one checkpoint chunk, so that a transfer takes several.
const CHUNK: u32 = 100;

/// Records of [`BODY`] that fill a segment.
pub(super) const FILL: u64 = 6;
pub(super) static BODY: [u8; 7_000] = [7; 7_000];

/// A copy that does not run, and the primary it asks.
#[derive(Debug, Clone, Copy)]
struct Asker {
    actor: usize,
    primary: usize,
    nonvoting: bool,
    nonce: u8,
}

/// A voter of `primary`'s view.
fn voter(actor: usize, primary: usize) -> Asker {
    Asker {
        actor,
        primary,
        nonvoting: false,
        nonce: 1,
    }
}

impl Asker {
    fn nonvoting(self) -> Self {
        Self {
            nonvoting: true,
            ..self
        }
    }

    /// The same copy with a fresh attempt.
    fn again(self) -> Self {
        Self {
            nonce: self.nonce + 1,
            ..self
        }
    }

    fn nonce(self) -> RequestId {
        RequestId::from_bytes([self.nonce; 16])
    }

    /// Say to the primary what `encode` writes.
    fn say(
        self,
        cluster: &mut Cluster,
        encode: impl FnOnce(NodeId, LinkSessionId, &mut [u8]) -> ControlEncoding,
    ) {
        cluster.tell(self.actor, self.primary, encode);
    }

    /// The first thing the primary sends this copy that `pick` takes.
    fn hear<T>(
        self,
        cluster: &mut Cluster,
        pick: impl Fn(ReplicaMessage<'_>) -> Option<T>,
    ) -> Option<T> {
        let configuration = config("/unused", 4).configuration.configuration();
        let session = cluster.sessions[self.primary][self.actor];
        let binding = wire::PeerBinding::new(configuration, node(self.primary), session).unwrap();
        for _ in 0..TURNS {
            cluster.steps(1);
            let unread = std::mem::take(cluster.transport.unread.as_mut().unwrap());
            let mut messages = unread.into_iter();
            while let Some((to, message)) = messages.next() {
                let heard = message
                    .routed_packet()
                    .filter(|_| to == self.actor)
                    .and_then(|(_, frames)| {
                        wire::decode(&frames, binding, WireLimits::default()).ok()
                    })
                    .and_then(&pick);
                if heard.is_some() {
                    let unread = cluster.transport.unread.as_mut().unwrap();
                    unread.extend(messages);
                    return heard;
                }
            }
        }
        None
    }

    /// Send the request in `scope` twice, as the network may.
    fn request(self, cluster: &mut Cluster, scope: Scope) {
        let request = RecoveryRequest {
            scope,
            request_id: RequestId::from_bytes([200; 16]),
            nonce: self.nonce(),
            nonvoting: self.nonvoting,
            newcomer: false,
        };
        let session = cluster.sessions[self.primary][self.actor];
        let message = request_from(self.actor as u8, request, session);
        let now = cluster.now;
        let primary = cluster.normal(self.primary);
        primary.receive(&message, now).unwrap();
        primary.receive(&message, now).unwrap();
    }

    /// Ask once in `scope`.
    fn ask_once(self, cluster: &mut Cluster, scope: Scope) -> Option<RecoveryResponse> {
        self.request(cluster, scope);
        let answer = self.hear(cluster, |message| match message {
            ReplicaMessage::Recovery(RecoveryMessage::State(state)) => Some(state.response),
            _ => None,
        })?;
        assert_eq!(answer.nonce, self.nonce());
        Some(answer)
    }

    /// Ask in `scope`, as often as a copy repeats itself.
    fn ask_in(self, cluster: &mut Cluster, scope: Scope) -> Option<RecoveryResponse> {
        (0..3).find_map(|_| self.ask_once(cluster, scope))
    }

    fn ask(self, cluster: &mut Cluster) -> Option<RecoveryResponse> {
        let scope = cluster.status(self.primary).scope;
        self.ask_in(cluster, scope)
    }

    /// The request for the chunk of the offered checkpoint at `offset`.
    fn chunk_request(self, offer: &RecoveryResponse, offset: usize) -> CheckpointRequest {
        CheckpointRequest {
            scope: offer.scope,
            request_id: RequestId::from_bytes([210; 16]),
            source: self.source(offer),
            nonce: self.nonce(),
            offset: offset as u64,
            max_bytes: CHUNK,
        }
    }

    fn read(self, cluster: &mut Cluster, request: CheckpointRequest) -> Option<Vec<u8>> {
        self.say(cluster, |sender, session, metadata| {
            let message = CheckpointMessage::Request(request);
            wire::encode_checkpoint(sender, session, message, metadata, WireLimits::default())
                .unwrap()
        });
        self.hear(cluster, |message| match message {
            ReplicaMessage::Checkpoint(CheckpointMessage::Chunk {
                request: answered,
                bytes,
            }) if answered == request => Some(bytes.to_vec()),
            _ => None,
        })
    }

    /// The chunk of the offered checkpoint at `offset`.
    fn chunk(
        self,
        cluster: &mut Cluster,
        offer: &RecoveryResponse,
        offset: usize,
    ) -> Option<Vec<u8>> {
        self.read(cluster, self.chunk_request(offer, offset))
    }

    /// The rest of the offered checkpoint after `state`, whole.
    fn state(self, cluster: &mut Cluster, offer: &RecoveryResponse, mut state: Vec<u8>) -> Vec<u8> {
        let bytes = anchor(offer).state_bytes as usize;
        while state.len() < bytes {
            let chunk = self.chunk(cluster, offer, state.len());
            let chunk = chunk.unwrap_or_else(|| {
                panic!("{self:?} at {}: {:#?}", state.len(), cluster.statuses())
            });
            state.extend(chunk);
        }
        assert_eq!(state.len(), bytes);
        state
    }

    /// The request for the first offered operations.
    fn fetch_request(self, offer: &RecoveryResponse) -> FetchOps {
        FetchOps {
            scope: offer.scope,
            request_id: RequestId::from_bytes([220; 16]),
            source: self.source(offer),
            predecessor: anchor(offer).predecessor,
            max_operations: 2,
            max_body_bytes: actor_config().transfer.max_body_bytes as u32,
        }
    }

    /// The end of the operations that answer `request`.
    fn fetch(self, cluster: &mut Cluster, request: FetchOps) -> Option<Prefix> {
        self.say(cluster, |sender, session, metadata| {
            wire::encode_fetch(sender, session, request, metadata, WireLimits::default()).unwrap()
        });
        self.hear(cluster, |message| match message {
            ReplicaMessage::Ops(batch) => {
                batch.validate_response(request).unwrap();
                Some(batch.end())
            }
            _ => None,
        })
    }

    /// Fetch the offered operations after the retained boundary.
    fn operations(self, cluster: &mut Cluster, offer: &RecoveryResponse) {
        let mut request = self.fetch_request(offer);
        while request.predecessor != request.source.accepted {
            let end = self.fetch(cluster, request);
            request.predecessor =
                end.unwrap_or_else(|| panic!("{request:?}: {:#?}", cluster.statuses()));
        }
    }

    /// Take everything `offer` names.
    fn take(self, cluster: &mut Cluster, offer: &RecoveryResponse) -> Vec<u8> {
        let state = self.state(cluster, offer, Vec::new());
        self.operations(cluster, offer);
        state
    }

    /// Tell the primary that this copy holds its log through `prefix`.
    fn acknowledge(self, cluster: &mut Cluster, prefix: Prefix) {
        let ack = PrepareOk {
            scope: cluster.status(self.primary).scope,
            durable: prefix,
        };
        self.say(cluster, |sender, session, metadata| {
            wire::encode_control(sender, session, Control::PrepareOk { ack }, metadata).unwrap()
        });
    }

    fn source(self, offer: &RecoveryResponse) -> LogSource {
        let log = offer.primary.unwrap();
        LogSource {
            voter: node(self.primary),
            generation: log.generation,
            accepted: log.accepted,
        }
    }
}

fn anchor(offer: &RecoveryResponse) -> CheckpointAnchor {
    let log = offer.primary.expect("the primary answers");
    log.checkpoint.expect("the primary retired its first log")
}

impl Cluster {
    /// Stop `actor` without its links, and speak for it from now on.
    fn silence(&mut self, actor: usize) {
        self.transport.stopped.push(actor);
        self.transport.unread.get_or_insert_default();
    }

    /// Confirm record `sequence` through `leader`.
    pub(super) fn append(&mut self, leader: usize, sequence: u64) {
        self.submit(leader, "append", |buffer| {
            buffer.prepare_append(append(12, sequence, 1)).unwrap();
        });
    }

    /// Send record `sequence` through `leader` without waiting for its
    /// confirmation.
    pub(super) fn send(&mut self, leader: usize, sequence: u64) -> PendingProposal {
        let mut buffer = self.buffers[leader].take().unwrap();
        buffer.clear();
        buffer.prepare_append(append(12, sequence, 1)).unwrap();
        self.lanes[leader].try_submit(buffer).unwrap()
    }

    /// Confirm record `sequence` of [`BODY`] through `leader`.
    pub(super) fn append_large(&mut self, leader: usize, sequence: u64) {
        // The leader refuses records until it has its next segment, which
        // it allocates in the background.
        let mut tries = 0..200;
        while tries.next().is_some() {
            let outcome = self.answer(leader, "fill", |buffer| {
                let mut request = append(12, sequence, 1);
                request.records[0].parts = vec![&BODY[..]].into();
                buffer.prepare_append(request).unwrap();
            });
            match outcome {
                ProposalOutcome::Committed { .. } => break,
                ProposalOutcome::Invalid(JournalError::RollCapacity) => self.steps(5),
                outcome => panic!("fill: {outcome:?}"),
            }
        }
        assert!(!tries.is_empty(), "{:#?}", self.statuses());
    }

    /// Fill a segment through `leader` with records from `sequence` on, and
    /// let them age until every actor of `retiring` removed its first one.
    pub(super) fn retire_full(&mut self, leader: usize, sequence: u64, retiring: &[usize]) {
        for sequence in sequence..sequence + FILL {
            self.append_large(leader, sequence);
        }
        let first: Vec<_> = (retiring.iter())
            .map(|&actor| oldest_segment(self, actor))
            .collect();
        CLOCK.with(|clock| clock.set(clock.get() + 10_000));
        for (&actor, first) in retiring.iter().zip(first) {
            let removed = self.run_until_oldest(actor, |oldest| oldest > first);
            assert!(removed, "{actor} kept {first:?}: {:#?}", self.statuses());
        }
    }

    pub(super) fn run_until_oldest(
        &mut self,
        actor: usize,
        done: impl Fn(Option<u64>) -> bool,
    ) -> bool {
        for _ in 0..100_000 {
            if done(oldest_segment(self, actor)) {
                return true;
            }
            self.steps(1);
        }
        false
    }

    pub(super) fn finish(self) {
        CLOCK.with(|clock| clock.set(123));
        self.close();
    }
}

/// Three brokers that all retired their first segment, and the next sequence.
fn retired_cluster() -> (Cluster, u64) {
    CLOCK.with(|clock| clock.set(1_000));
    let mut cluster = Cluster::new();
    cluster.submit(0, "create", create);
    cluster.retire_full(0, 0, &[0, 1, 2]);
    (cluster, FILL)
}

/// Broker 1 installed view 1 and waits for its first backup. Broker 0, which
/// led before, lost its links. Broker 2 stopped after it voted, and the tests
/// speak for it. The new view starts with a record that neither of them knows
/// to be confirmed.
fn waiting_primary() -> Cluster {
    let (mut cluster, sequence) = retired_cluster();
    let accepted = cluster.status(1).normal.unwrap().accepted;
    let _unconfirmed = cluster.send(0, sequence);
    let sent = cluster.run_until(|nodes| nodes[1].status().normal.unwrap().accepted != accepted);
    assert!(sent, "{:#?}", cluster.statuses());
    cluster.cut(0);
    cluster.now += Duration::from_secs(3);
    let installed = cluster.run_until(|nodes| {
        let normal = nodes[1].status().normal;
        normal.is_some_and(|normal| normal.scope.view == 1)
    });
    assert!(installed, "{:#?}", cluster.statuses());
    assert_eq!(cluster.status(2).normal, None, "it installed the view");
    cluster.silence(2);
    waits(&cluster);
    cluster
}

/// Broker 1 leads view 1 and has no backup yet.
fn waits(cluster: &Cluster) {
    let status = cluster.status(1);
    assert_eq!(status.scope.view, 1);
    assert!(!status.application_ready);
    let normal = status.normal.unwrap();
    assert!(normal.committed.op < normal.accepted.op, "{normal:?}");
}

/// The voter gets everything the view starts with, since nothing commits
/// before a backup holds all of it. A copy that does not vote would vote on
/// one broker's word, and gets nothing, nor does a voter of another view.
#[test]
fn a_primary_without_a_backup_serves_a_voter_of_its_view_and_nobody_else() {
    let mut cluster = waiting_primary();
    let asker = voter(2, 1);
    let scope = cluster.status(1).scope;
    assert_eq!(asker.nonvoting().ask(&mut cluster), None);
    for view in [0, 2, 4] {
        assert_eq!(asker.ask_in(&mut cluster, Scope { view, ..scope }), None);
    }
    let offer = asker.ask(&mut cluster).expect("an answer to a voter");
    let normal = cluster.status(1).normal.unwrap();
    let log = offer.primary.unwrap();
    assert_eq!(offer.scope, scope);
    assert_eq!(
        (log.accepted, log.committed),
        (normal.accepted, normal.committed)
    );
    let state = asker.take(&mut cluster, &offer);
    // The offer is no answer to a copy that lost its vote, whatever it asks.
    assert_eq!(asker.nonvoting().ask(&mut cluster), None);
    assert_eq!(asker.again().nonvoting().ask(&mut cluster), None);
    assert_eq!(asker.ask(&mut cluster), Some(offer), "one offer a nonce");
    assert_eq!(asker.take(&mut cluster, &offer), state);
    waits(&cluster);
    cluster.finish();
}

#[test]
fn a_primary_that_suspects_its_view_goes_on_serving_its_voter() {
    let mut cluster = waiting_primary();
    let asker = voter(2, 1);
    let offer = asker.ask(&mut cluster).expect("an answer to a voter");
    let first = asker.chunk(&mut cluster, &offer, 0).unwrap();
    cluster.now += Duration::from_secs(20);
    suspects(&mut cluster, asker);
    asker.state(&mut cluster, &offer, first);
    asker.operations(&mut cluster, &offer);
    // It takes a new request as well.
    let asker = asker.again();
    let offer = asker.ask(&mut cluster).expect("an answer to a voter");
    asker.take(&mut cluster, &offer);
    suspects(&mut cluster, asker);
    waits(&cluster);
    // The view that it asks to leave still begins with this voter.
    asker.acknowledge(&mut cluster, offer.primary.unwrap().accepted);
    let active = cluster.run_until(|nodes| leader(nodes) == Some(1));
    assert!(active, "{:#?}", cluster.statuses());
    assert_eq!(cluster.status(1).scope.view, 1);
    cluster.finish();
}

/// The primary asks `asker` to leave their view.
fn suspects(cluster: &mut Cluster, asker: Asker) {
    let scope = cluster.status(asker.primary).scope;
    let exit = asker.hear(cluster, |message| match message {
        ReplicaMessage::Control(Control::ExitView(left)) => Some(left),
        _ => None,
    });
    assert_eq!(exit, Some(scope));
}

/// Another backup makes the primary active while the voter still reads. The
/// primary confirms records and retires what the voter was offered.
#[test]
fn an_offer_outlives_the_activation_and_later_retirement_of_its_primary() {
    let mut cluster = waiting_primary();
    let asker = voter(2, 1);
    let offer = asker.ask(&mut cluster).expect("an answer to a voter");
    let first = asker.chunk(&mut cluster, &offer, 0).unwrap();
    let pinned = oldest_segment(&cluster, 1);

    cluster.join(0, 1, LinkSessionId::from_bytes([70; 16]));
    let active = cluster.run_until(|nodes| leader(nodes) == Some(1));
    assert!(active, "{:#?}", cluster.statuses());
    let second = asker.chunk(&mut cluster, &offer, first.len()).unwrap();
    cluster.retire_full(1, FILL + 1, &[0]);
    cluster.steps(5_000);
    assert_eq!(oldest_segment(&cluster, 1), pinned);
    asker.state(&mut cluster, &offer, [first, second].concat());
    asker.operations(&mut cluster, &offer);

    // The next offer starts where the log starts now, and replaces this one.
    let asker = asker.again();
    let later = asker.ask(&mut cluster).expect("an answer to a voter");
    assert!(anchor(&later).predecessor.op > anchor(&offer).predecessor.op);
    asker.take(&mut cluster, &later);
    let released = cluster.run_until_oldest(1, |oldest| oldest > pinned);
    assert!(released, "{pinned:?}: {:#?}", cluster.statuses());
    assert_eq!(cluster.leader(), Some(1));
    assert_eq!(cluster.status(1).scope.view, 1);
    cluster.finish();
}

/// A lost link ends the attempt it carried. The voter that comes back asks
/// with a fresh nonce, and the view goes on.
#[test]
fn a_waiting_primary_ends_an_attempt_with_its_link_and_takes_the_next() {
    let mut cluster = waiting_primary();
    let asker = voter(2, 1);
    let offer = asker.ask(&mut cluster).expect("an answer to a voter");
    asker.chunk(&mut cluster, &offer, 0).unwrap();
    cluster.disconnect(1, 2);
    cluster.steps(100);
    cluster.connect(1, 2, LinkSessionId::from_bytes([71; 16]));
    assert_eq!(asker.chunk(&mut cluster, &offer, 0), None);
    assert_eq!(asker.ask(&mut cluster), None);
    let asker = asker.again();
    let offer = asker.ask(&mut cluster).expect("an answer to a voter");
    asker.take(&mut cluster, &offer);
    waits(&cluster);
    cluster.finish();
}

/// Broker 1 missed a record and stopped. Broker 0 leads on with broker 2.
fn lagging_voter() -> Cluster {
    let (mut cluster, sequence) = retired_cluster();
    cluster.wait_caught_up(1, "the voter");
    cluster.silence(1);
    cluster.append(0, sequence);
    cluster
}

/// The view may last for years, and so would a pin.
#[test]
fn an_offer_ends_once_its_voter_holds_it_while_the_view_goes_on() {
    let mut cluster = lagging_voter();
    let asker = voter(1, 0);
    let offer = asker.ask(&mut cluster).expect("an answer to a voter");
    let pinned = oldest_segment(&cluster, 0);
    let end = offer.primary.unwrap().accepted;
    assert_eq!(end, cluster.status(0).normal.unwrap().committed);
    cluster.retire_full(0, FILL + 1, &[2]);
    // Less than the offer is not enough.
    asker.acknowledge(&mut cluster, anchor(&offer).position);
    cluster.steps(5_000);
    assert_eq!(oldest_segment(&cluster, 0), pinned);
    asker.take(&mut cluster, &offer);

    asker.acknowledge(&mut cluster, end);
    let released = cluster.run_until_oldest(0, |oldest| oldest > pinned);
    assert!(released, "{pinned:?}: {:#?}", cluster.statuses());
    assert_eq!(asker.ask(&mut cluster), None, "that attempt is over");
    assert_eq!(cluster.leader(), Some(0));
    assert_eq!(cluster.status(0).scope.view, 0);
    cluster.finish();
}

/// The voter is the first backup of the view. What it took makes the primary
/// active, and nothing stays pinned for it.
#[test]
fn a_waiting_primary_becomes_active_through_the_voter_it_served() {
    let mut cluster = waiting_primary();
    let asker = voter(2, 1);
    let offer = asker.ask(&mut cluster).expect("an answer to a voter");
    let pinned = oldest_segment(&cluster, 1);
    asker.take(&mut cluster, &offer);
    waits(&cluster);
    let end = offer.primary.unwrap().accepted;
    asker.acknowledge(&mut cluster, end);
    let active = cluster.run_until(|nodes| leader(nodes) == Some(1));
    assert!(active, "{:#?}", cluster.statuses());
    assert_eq!(cluster.status(1).normal.unwrap().committed, end);
    assert_eq!(asker.chunk(&mut cluster, &offer, 0), None);

    cluster.join(0, 1, LinkSessionId::from_bytes([72; 16]));
    cluster.retire_full(1, FILL + 1, &[1]);
    assert!(oldest_segment(&cluster, 1) > pinned);
    assert_eq!(cluster.status(1).scope.view, 1);
    cluster.finish();
}

/// The voter catches up by itself while the primary still pins its log for it.
#[test]
fn an_offer_that_its_voter_no_longer_needs_leaves_no_pin() {
    let mut cluster = lagging_voter();
    let mut asker = voter(1, 0);
    let mut sequence = FILL + 1;
    for turns in 0..6 {
        let scope = cluster.status(0).scope;
        asker.request(&mut cluster, scope);
        cluster.steps(turns);
        let committed = cluster.status(0).normal.unwrap().committed;
        asker.acknowledge(&mut cluster, committed);
        cluster.retire_full(0, sequence, &[0]);
        sequence += FILL;
        asker = asker.again();
    }
    assert_eq!(cluster.status(0).scope.view, 0);
    cluster.finish();
}

#[test]
fn a_voter_that_holds_the_log_gets_no_offer() {
    let mut cluster = lagging_voter();
    let asker = voter(1, 0);
    // Retention adds operations of its own.
    let mut last = (Prefix::GENESIS, 0);
    let idle = cluster.run_until(|nodes| {
        let committed = nodes[0].status().normal.unwrap().committed;
        let turns = if committed == last.0 { last.1 + 1 } else { 0 };
        last = (committed, turns);
        turns > 2 * TURNS
    });
    assert!(idle, "{:#?}", cluster.statuses());
    asker.acknowledge(&mut cluster, last.0);
    assert_eq!(asker.ask(&mut cluster), None);
    // It asks again once it misses something.
    cluster.append(0, FILL + 1);
    let offer = asker.ask(&mut cluster).expect("an answer to a voter");
    asker.take(&mut cluster, &offer);
    cluster.finish();
}

/// Both followers of a primary ask it at once, one of them without a vote.
/// Each gets the end of the log that is safe for it, and neither waits for the
/// other. The primary has a record that nobody confirms, so it suspects the
/// view meanwhile.
#[test]
fn a_voter_and_a_copy_without_a_vote_are_served_side_by_side() {
    let mut cluster = lagging_voter();
    cluster.silence(2);
    let _unconfirmed = cluster.send(0, FILL + 1);
    cluster.steps(100);
    let (voter, other) = (voter(1, 0), voter(2, 0).nonvoting());
    let offer = voter.ask(&mut cluster).expect("an answer to a voter");
    let first = voter.chunk(&mut cluster, &offer, 0).unwrap();
    let whole = other.ask(&mut cluster).expect("an answer to a copy");
    let normal = cluster.status(0).normal.unwrap();
    assert!(normal.committed.op < normal.accepted.op, "{normal:?}");
    assert_eq!(offer.primary.unwrap().accepted, normal.committed);
    assert_eq!(whole.primary.unwrap().accepted, normal.accepted);

    cluster.now += Duration::from_secs(20);
    suspects(&mut cluster, voter);
    let one = other.chunk(&mut cluster, &whole, 0).unwrap();
    let state = voter.state(&mut cluster, &offer, first);
    voter.operations(&mut cluster, &offer);
    // What ends the voter's offer leaves the other one alone.
    voter.acknowledge(&mut cluster, normal.committed);
    assert_eq!(voter.ask(&mut cluster), None);
    assert_eq!(voter.chunk(&mut cluster, &offer, 0), None);
    assert_eq!(other.state(&mut cluster, &whole, one), state);
    other.operations(&mut cluster, &whole);
    assert_eq!(cluster.status(0).scope.view, 0);
    assert!(cluster.status(0).application_ready);
    cluster.finish();
}

/// A voter that loses its vote gets the whole log even under a nonce that it
/// used before, and as a voter again only what is confirmed.
#[test]
fn an_offer_to_a_voter_never_answers_a_copy_without_a_vote() {
    let mut cluster = lagging_voter();
    cluster.silence(2);
    let _unconfirmed = cluster.send(0, FILL + 1);
    cluster.steps(100);
    let normal = cluster.status(0).normal.unwrap();
    assert!(normal.committed.op < normal.accepted.op, "{normal:?}");
    let asker = voter(1, 0);
    for (asker, end) in [
        (asker, normal.committed),
        (asker.nonvoting(), normal.accepted),
        (asker, normal.committed),
    ] {
        let offer = asker.ask(&mut cluster).expect("an answer");
        assert_eq!(offer.primary.unwrap().accepted, end, "{asker:?}");
        asker.take(&mut cluster, &offer);
    }
    cluster.finish();
}

/// Nothing a peer makes up gets history or stops the primary, and the offer
/// stands.
#[test]
fn requests_that_fit_no_offer_are_harmless() {
    let mut cluster = waiting_primary();
    let asker = voter(2, 1);
    let offer = asker.ask(&mut cluster).expect("an answer to a voter");
    let scope = Scope {
        view: 4,
        ..offer.scope
    };
    let source = LogSource {
        generation: JournalGeneration(1),
        ..asker.source(&offer)
    };

    let end = anchor(&offer).state_bytes;
    let chunk = asker.chunk_request(&offer, 0);
    let nonce = asker.again().nonce();
    for request in [
        CheckpointRequest { scope, ..chunk },
        CheckpointRequest { source, ..chunk },
        CheckpointRequest { nonce, ..chunk },
        CheckpointRequest {
            offset: end,
            ..chunk
        },
    ] {
        assert_eq!(asker.read(&mut cluster, request), None, "{request:?}");
    }

    let fetch = asker.fetch_request(&offer);
    let forked = Prefix {
        digest: fetch.source.accepted.digest,
        ..fetch.predecessor
    };
    for request in [
        FetchOps { scope, ..fetch },
        FetchOps { source, ..fetch },
        FetchOps {
            predecessor: forked,
            ..fetch
        },
    ] {
        assert_eq!(asker.fetch(&mut cluster, request), None, "{request:?}");
    }
    // One with larger limits than the primary gets what those of the primary
    // allow.
    let too_much = actor_config().transfer.max_body_bytes as u32 + 1;
    let larger = CheckpointRequest {
        max_bytes: too_much,
        ..chunk
    };
    assert!(asker.read(&mut cluster, larger).is_some());
    let larger = FetchOps {
        max_body_bytes: too_much,
        ..fetch
    };
    assert!(asker.fetch(&mut cluster, larger).is_some());
    asker.take(&mut cluster, &offer);
    waits(&cluster);
    cluster.finish();
}

/// A leader that stopped with a record nobody confirmed resumes its view and
/// waits for a backup that holds the record. The voter that lacks what comes
/// before it takes the whole log.
#[test]
fn a_primary_that_resumed_its_view_serves_a_voter_that_lacks_its_tail() {
    let (mut cluster, sequence) = retired_cluster();
    cluster.wait_caught_up(1, "the voter");
    cluster.silence(1);
    cluster.silence(2);
    let _unconfirmed = cluster.send(0, sequence);
    cluster.steps(100);
    let stopped = cluster.status(0).normal.unwrap();
    assert!(stopped.committed.op < stopped.accepted.op, "{stopped:?}");
    cluster.reopen(0, LinkSessionId::from_bytes([73; 16]), |stop| stop);
    let resumed = cluster.run_until(|nodes| nodes[0].status().normal.is_some());
    assert!(resumed, "{:#?}", cluster.statuses());
    assert!(!cluster.status(0).application_ready);

    let asker = voter(1, 0);
    assert_eq!(asker.nonvoting().ask(&mut cluster), None);
    let offer = asker.ask(&mut cluster).expect("an answer to a voter");
    assert_eq!(offer.primary.unwrap().accepted, stopped.accepted);
    // It holds the confirmed records, but not the last one.
    asker.acknowledge(&mut cluster, stopped.committed);
    asker.take(&mut cluster, &offer);
    asker.acknowledge(&mut cluster, stopped.accepted);
    let active = cluster.run_until(|nodes| leader(nodes) == Some(0));
    assert!(active, "{:#?}", cluster.statuses());
    assert_eq!(cluster.status(0).scope.view, 0);
    assert_eq!(asker.chunk(&mut cluster, &offer, 0), None);
    cluster.finish();
}

/// How long broker 2, which missed a few batches, takes to become the first
/// backup of view 1, while broker 0 reads the checkpoint without a pause or
/// asks for nothing.
fn first_backup(reading: bool) -> Duration {
    let (mut cluster, sequence) = retired_cluster();
    cluster.wait_caught_up(2, "the backup");
    cluster.cut(2);
    for sequence in sequence..sequence + 24 {
        cluster.append(0, sequence);
    }
    cluster.wait_caught_up(1, "the next primary");
    cluster.silence(0);
    cluster.transport.starved = Some(2);
    cluster.join(1, 2, LinkSessionId::from_bytes([74; 16]));
    cluster.now += Duration::from_secs(3);
    let installed = cluster.run_until(|nodes| {
        let normal = nodes[1].status().normal;
        normal.is_some_and(|normal| normal.scope.view == 1)
    });
    assert!(installed, "{:#?}", cluster.statuses());
    let asker = voter(0, 1);
    let offer = asker.ask(&mut cluster).expect("an answer to a voter");

    cluster.transport.starved = None;
    let start = cluster.now;
    while cluster.leader() != Some(1) {
        if reading {
            asker.chunk(&mut cluster, &offer, 0).unwrap();
        } else {
            cluster.steps(1);
        }
        assert_eq!(cluster.status(1).scope.view, 1);
    }
    let took = cluster.now.checked_sub(start).unwrap();
    cluster.finish();
    took
}

/// A read for the voter holds the journal most of the time. A backup whose
/// fetches met it only by chance would wait for a retry again and again.
#[test]
fn a_voter_that_reads_does_not_hold_up_the_first_backup() {
    let (reading, alone) = (first_backup(true), first_backup(false));
    assert!(reading < 2 * alone, "{reading:?}, and {alone:?} alone");
}

/// A shard visits a partition only when something wakes it. A request that
/// left the primary without a turn would wait for a timer.
#[test]
fn a_waiting_primary_serves_its_voter_on_wakeups_alone() {
    let mut cluster = waiting_primary();
    let mark = Mark(AtomicBool::new(true));
    cluster.transport.drowsy = Some((1, Arc::new(mark)));
    let asker = voter(2, 1);
    let scope = cluster.status(1).scope;
    let offer = asker.ask_once(&mut cluster, scope);
    asker.take(&mut cluster, &offer.expect("an answer to a voter"));
    waits(&cluster);
    cluster.finish();
}
