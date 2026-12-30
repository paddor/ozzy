//! A copy that cannot take the checkpoint it is offered, for want of room or
//! memory or for good. It keeps its log, its view, and its vote, says what it
//! waits for, and goes on by itself.

use super::asking_voter::FILL;
use super::catching_up::{
    COARSE, COPY, NEXT, STRIDE, at_every_moment, at_moments, left_behind, session,
};
use super::donor_memory::{GOES_ON, fill, logged, shard_memory};
use super::recovery_room::{RESERVE, SEGMENT};
use super::retired_base::{oldest_segment, segments};
use super::*;
use crate::memory::Owner;
use crate::replica_actor::CheckpointWait;
use crate::transport::Frames;
use ozzy_replication::recovery::CheckpointAnchor;
use ozzy_replication::wire::{self, RecoveryMessage, ReplicaMessage, WireLimits};
use std::cell::{Cell, RefCell};

/// An offer of a checkpoint from `from` for the group with this number, as
/// `forge` changes it.
pub(in super::super) fn forged(
    message: &Message,
    group: u8,
    from: usize,
    forge: &Forgery,
) -> Message {
    let journal = actor_journal(group, 0, ActorSettings::default());
    let configuration = journal.configuration.configuration();
    let session = envelope(message).session.unwrap();
    let binding = wire::PeerBinding::new(configuration, node(from), session).unwrap();
    let limits = WireLimits::default();
    let (route, frames) = message.routed_packet().unwrap();
    let Ok(ReplicaMessage::Recovery(RecoveryMessage::State(mut state))) =
        wire::decode(&frames, binding, limits)
    else {
        panic!("not an offer: {message:?}");
    };
    forge(&mut state.response);
    let mut metadata = [0; 1024];
    let encoded =
        wire::encode_recovery_state(node(from), session, state, &mut metadata, limits).unwrap();
    Message::multipart([
        Bytes::copy_from_slice(route),
        Bytes::copy_from_slice(&encoded.header),
        Bytes::copy_from_slice(&metadata[..encoded.metadata_bytes]),
        Bytes::new(),
    ])
}

fn anchor(offer: &mut RecoveryResponse) -> &mut CheckpointAnchor {
    let log = offer.primary.as_mut().unwrap();
    log.checkpoint.as_mut().unwrap()
}

/// A checkpoint that no copy can read.
pub(in super::super) fn foreign_schema(offer: &mut RecoveryResponse) {
    anchor(offer).schema = Digest::from_bytes([1; 32]);
}

fn waits(nodes: &[Node]) -> Option<CheckpointWait> {
    nodes[COPY].status().checkpoint_wait
}

const NO_ROOM: &str = "no room on the device for another log";
const UNFIT: &str = "exceeds its limits, or has another schema";

impl Cluster {
    /// Wait until the copy says that it waits for `why`. `false` if it had
    /// all it needed to install what it was offered.
    fn runs_short(&mut self, why: CheckpointWait) -> bool {
        let settled = self.pass_until(|nodes| {
            let normal = nodes[COPY].status().normal;
            waits(nodes) == Some(why) || normal.is_some_and(|normal| normal.accepted.op.0 > FILL)
        });
        assert!(settled, "{:#?}", self.statuses());
        waits(&self.nodes).is_some()
    }

    /// How often the copy got an offer. It asks more than once for one.
    fn offers(&self) -> usize {
        let sent = self.transport.sent.as_ref().unwrap();
        let offers = sent
            .iter()
            .filter(|(_, kind)| *kind == Opcode::RecoveryState);
        offers.count()
    }

    /// Let `seconds` pass. The view must hold.
    fn wait_out(&mut self, seconds: u64) {
        let end = self.now + Duration::from_secs(seconds);
        while self.now < end {
            self.pass_until(|_| true);
            for status in self.statuses() {
                assert_eq!(status.scope.view, 0);
            }
        }
    }
}

/// The space ends at moments `stride` steps apart. The copy has to wait for
/// room more than `least` times.
fn run_out_of_room(stride: usize, least: u32) {
    // The others have nothing left to write, for the device is theirs too.
    let prepare = || {
        let mut cluster = left_behind();
        cluster.steps(500);
        cluster
    };
    let short = Cell::new(0);
    at_moments(stride, prepare, |cluster| {
        let used = cluster.controller.image().used_space();
        cluster.controller.limit_space(Some(used));
        short.set(short.get() + u32::from(cluster.runs_short(CheckpointWait::Room)));
        cluster.controller.limit_space(None);
        (0, NEXT)
    });
    assert!(short.get() > least, "{short:?}");
}

#[test]
fn a_copy_without_room_goes_on_once_there_is_some() {
    run_out_of_room(COARSE, 4);
}

/// A copy with a memory of its own.
fn left_behind_with_memory() -> (Cluster, Owner) {
    let memory = shard_memory();
    MEMORY.set(Some((COPY as u8, memory.clone())));
    let mut cluster = left_behind();
    MEMORY.set(None);
    // The log after the checkpoint needs memory of its own.
    cluster.append_large(0, NEXT);
    (cluster, memory)
}

#[test]
fn a_copy_without_memory_at_any_moment_goes_on_once_there_is_some() {
    let memory = RefCell::new(None);
    let prepare = || {
        let (cluster, own) = left_behind_with_memory();
        memory.replace(Some(own));
        cluster
    };
    let short = Cell::new(0);
    at_every_moment(prepare, |cluster| {
        let held = fill(memory.borrow().as_ref().unwrap());
        short.set(short.get() + u32::from(cluster.runs_short(CheckpointWait::Memory)));
        drop(held);
        (0, NEXT + 1)
    });
    assert!(short.get() > 10, "{short:?}");
}

/// A primary that was slow to answer gets more time each time. That time is not
/// for a lack that is the copy's own: the copy pauses for it before it would
/// have to suspect the view.
#[test]
fn a_copy_that_waited_long_for_an_offer_pauses_for_memory_before_it_votes() {
    let (mut cluster, memory) = left_behind_with_memory();
    cluster.transport.sent = Some(Vec::new());
    cluster.transport.drops = Some(Opcode::RecoveryState);
    cluster.come_back(0);
    cluster.wait_out(10);
    let held = fill(&memory);
    cluster.transport.drops = None;
    assert!(cluster.runs_short(CheckpointWait::Memory));
    let sent = cluster.transport.sent.as_ref().unwrap();
    assert!(!sent.contains(&(COPY, Opcode::ExitView)));

    drop(held);
    cluster.catch_up(0, "there is memory");
    cluster.finish();
}

/// Nobody else could confirm what the primary holds, and the primary may not
/// lose its view for a copy that has to wait. The copy asks now and then.
#[test]
fn a_copy_that_waits_for_room_keeps_the_view_and_says_so_once() {
    let mut cluster = left_behind();
    cluster.stop(1, Stop::Disconnected);
    let mut unconfirmed = Box::pin(cluster.send(0, NEXT));
    let used = cluster.controller.image().used_space();
    cluster.come_back(0);
    cluster.transport.sent = Some(Vec::new());
    cluster.steps(80);
    cluster.controller.limit_space(Some(used));
    assert!(cluster.runs_short(CheckpointWait::Room));
    let offers = cluster.offers();
    cluster.wait_out(40);
    // Each time after one to two of the longest election timeouts of 8 s.
    assert!((2..=4).contains(&(cluster.offers() - offers)));
    assert_eq!((logged(NO_ROOM), logged(GOES_ON)), (1, 0));

    cluster.controller.limit_space(None);
    cluster.catch_up(0, "there is room");
    assert_eq!(waits(&cluster.nodes), None);
    assert_eq!((logged(NO_ROOM), logged(GOES_ON)), (1, 1));
    // Only the copy could confirm it.
    assert!(cluster.pass_until(|_| match poll(unconfirmed.as_mut()) {
        Poll::Ready(reply) => {
            let outcome = reply.unwrap().outcome;
            assert!(matches!(outcome, ProposalOutcome::Committed { .. }));
            true
        }
        Poll::Pending => false,
    }));
    cluster.finish();
}

/// A primary that starts again knows of no copy that waits. Its suspicion is
/// all that the copy hears.
#[test]
fn a_copy_that_waits_for_room_outlasts_a_restart_of_its_primary() {
    let mut cluster = left_behind();
    cluster.stop(1, Stop::Disconnected);
    cluster.come_back(0);
    cluster.steps(80);
    let full = |cluster: &mut Cluster| {
        let used = cluster.controller.image().used_space();
        cluster.controller.limit_space(Some(used));
    };
    full(&mut cluster);
    assert!(cluster.runs_short(CheckpointWait::Room));
    // The device is that of the primary, too.
    cluster.controller.limit_space(None);
    cluster.reopen(0, LinkSessionId::from_bytes([190; 16]), |stop| {
        Some(stop.expect("a leader whose log is durable stops cleanly"))
    });
    cluster.steps(200);
    full(&mut cluster);
    cluster.wait_out(20);
    assert_eq!(cluster.status(COPY).normal, None);

    cluster.controller.limit_space(None);
    cluster.catch_up(0, "there is room");
    assert!(cluster.pass_until(|nodes| waits(nodes).is_none()));
    cluster.append(0, NEXT);
    cluster.finish();
}

/// No checkpoint of its primary may stop the copy, whatever is wrong with it.
#[test]
fn a_copy_that_never_fits_stays_a_voter_and_asks_seldom() {
    let forgeries: [Forgery; 2] = [
        Box::new(foreign_schema),
        Box::new(|offer| anchor(offer).state_bytes = 1 << 30),
    ];
    for (index, forge) in forgeries.into_iter().enumerate() {
        let mut cluster = left_behind();
        cluster.transport.forge = Some(forge);
        cluster.transport.sent = Some(Vec::new());
        cluster.come_back(0);
        assert!(cluster.runs_short(CheckpointWait::Unfit), "forgery {index}");
        cluster.wait_out(15);
        // It may have asked twice before the first offer came.
        let offers = cluster.offers();
        assert!(offers <= 2, "{offers}");
        // The others go on without it. It cannot follow, and holds nobody up.
        // That its history is retired is enough to know of its primary.
        cluster.append(0, NEXT);
        cluster.transport.drops = Some(Opcode::Commit);
        cluster.wait_out(15);
        cluster.transport.drops = None;
        assert_eq!(cluster.offers(), offers);
        assert_ne!(cluster.status(COPY).normal, None);
        let sent = cluster.transport.sent.as_ref().unwrap();
        assert!(!sent.contains(&(COPY, Opcode::ExitView)));

        // It asks again, and this time the offer fits.
        cluster.transport.forge = None;
        while waits(&cluster.nodes).is_some() {
            cluster.wait_out(1);
        }
        cluster.catch_up(0, "the offer fits");
        assert_eq!((logged(UNFIT), logged(GOES_ON)), (index + 1, index + 1));
        cluster.rely_on_copy(NEXT + 1);
        cluster.finish();
    }
}

/// Every later record of the primary fills a quarter of a segment. The copy
/// may hold two segments, the primary has more.
fn left_behind_a_large_log() -> (Cluster, u64) {
    let mut cluster = left_behind();
    let end = NEXT + 3 * FILL;
    for sequence in NEXT..end {
        cluster.append_large(0, sequence);
    }
    cluster.segments = 2;
    (cluster, end)
}

/// The device takes the beginning of the log and not all of it. The copy
/// copies that part once, and not each time it asks.
#[test]
fn a_log_that_did_not_fit_is_not_copied_again_before_there_is_room() {
    let (mut cluster, end) = left_behind_a_large_log();
    cluster.segments = Cluster::settings().segments;
    cluster.steps(500);
    let used = cluster.controller.image().used_space();
    let room = RESERVE + 4 * SEGMENT;
    cluster.controller.limit_space(Some(used + room));
    cluster.come_back(0);
    cluster.copied();
    assert!(cluster.runs_short(CheckpointWait::Room));
    assert!(cluster.copied() > 0);
    cluster.transport.sent = Some(Vec::new());
    cluster.wait_out(60);
    assert!(cluster.offers() > 2);
    assert_eq!(cluster.copied(), 0);
    assert_eq!(waits(&cluster.nodes), Some(CheckpointWait::Room));
    assert_eq!((logged(NO_ROOM), logged(GOES_ON)), (1, 0));

    cluster.controller.limit_space(None);
    cluster.catch_up(0, "there is room");
    cluster.rely_on_copy(end);
    cluster.finish();
}

/// The copy may not hold as much as its primary does. Its shard and its vote
/// stay, and once it may, it catches up.
#[test]
fn a_copy_whose_store_is_too_small_for_the_log_stays_a_voter() {
    let (mut cluster, end) = left_behind_a_large_log();
    cluster.reopen(COPY, session(1), |_| None);
    assert!(cluster.runs_short(CheckpointWait::Unfit));
    let files = oldest_segment(&cluster, COPY);
    cluster.wait_out(70);
    assert_eq!(oldest_segment(&cluster, COPY), files);
    assert_eq!(waits(&cluster.nodes), Some(CheckpointWait::Unfit));

    cluster.segments = Cluster::settings().segments;
    cluster.reopen(COPY, session(2), |_| None);
    cluster.catch_up(0, "the log fits");
    cluster.rely_on_copy(end);
    cluster.finish();
}

/// A copy without a vote goes on asking, but seldom: each answer is a log. It
/// keeps nothing of the last one meanwhile.
#[test]
fn a_recovering_copy_whose_store_is_too_small_waits() {
    let (mut cluster, _) = left_behind_a_large_log();
    cluster.come_back(0);
    cluster.quarantine(COPY);
    let files: Vec<_> = segments(&cluster, COPY).collect();
    assert!(cluster.runs_short(CheckpointWait::Unfit));
    cluster.transport.sent = Some(Vec::new());
    let asked = |cluster: &Cluster| {
        let sent = cluster.transport.sent.as_ref().unwrap();
        sent.contains(&(COPY, Opcode::Recovery))
    };
    cluster.wait_out(70);
    // The empty log for the next attempt stays beside the old one.
    let kept = Vec::from_iter(segments(&cluster, COPY));
    assert!(kept.starts_with(&files) && kept.len() == files.len() + 1);
    assert!(!asked(&cluster));
    cluster.wait_out(20);
    assert!(asked(&cluster));
    assert!(matches!(cluster.nodes[COPY], Node::Recovering(_)));
    cluster.finish();
}

mod stress {
    use super::*;

    #[test]
    fn a_copy_without_room_at_any_moment_goes_on_once_there_is_some() {
        run_out_of_room(STRIDE, 10);
    }
}
