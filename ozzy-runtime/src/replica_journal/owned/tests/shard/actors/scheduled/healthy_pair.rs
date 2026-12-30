//! A healthy pair must progress while its third broker lags, stalls, or is
//! gone. Each model drives the scheduled actors over a modeled broker
//! transport and requires the pair to confirm and the lagging copy to catch up.

use super::*;
use crate::replica_actor::{ActorStatus, ProposalSubmitter, ScheduledRecovery};
use crate::replica_journal::ProposalBuffer;
use bytes::Bytes;
use ozzy_proto::Opcode;
use ozzy_replication::recovery::RecoveryResponse;
use ozzy_replication::wire::ControlEncoding;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Wake, Waker};

/// What it changes in an offer of a checkpoint.
pub(super) type Forgery = Box<dyn Fn(&mut RecoveryResponse)>;

mod asking_voter;
mod catching_up;
mod chaos;
mod cut_off_leader;
pub(in crate::replica_journal::owned::tests) mod donor_memory;
mod full_device;
mod full_retention;
mod kept_log;
mod recovery_room;
mod resumed_leader;
pub(super) mod retired_base;
mod returning;
mod segment_limit;
mod stray_fetches;
pub(super) mod waiting_copy;

#[test]
fn lagging_follower_catches_up_after_the_other_follower_stops() {
    for lagging in [2, 12] {
        for lost in [false, true] {
            for stop in [Stop::Silent, Stop::Refusing, Stop::Disconnected] {
                for head_start in [0, 5, 200] {
                    lagging_follower(Lag { lagging, lost }, stop, head_start);
                }
            }
        }
    }
}

#[test]
fn memory_blocked_follower_catches_up_after_the_other_follower_stops() {
    for lagging in [1, 3, 12] {
        for stop in [Stop::Silent, Stop::Refusing, Stop::Disconnected] {
            memory_blocked_follower(lagging, stop);
        }
    }
}

#[test]
fn lagging_follower_reconnects_while_the_other_follower_stops() {
    for lagging in [2, 12] {
        for delay in [0, 3, 300] {
            reconnecting_follower(lagging, delay);
        }
    }
}

#[test]
fn former_leaders_follow_and_catch_up_after_the_other_follower_stops() {
    for changes in 1..=3 {
        for lagging in [0, 3, 12] {
            former_leader(changes, lagging);
        }
    }
}

#[test]
fn lagging_follower_catches_up_while_the_other_follower_recovers() {
    for lagging in [0, 2, 12] {
        for reconnect in [0, 50, 5000] {
            recovering_peer(lagging, reconnect);
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Lag {
    /// Proposals follower 1 misses while follower 2 confirms them.
    lagging: u8,
    /// Its PEER data is dropped instead of waiting at the sender.
    lost: bool,
}

/// How the third broker leaves for good.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stop {
    /// It stops running; sends to it vanish.
    Silent,
    /// It stops reading; sends to it find a full queue.
    Refusing,
    /// Its links close, so the pair disconnects its sessions.
    Disconnected,
}

/// Follower 1 receives no data while follower 2 confirms `lag.lagging`
/// proposals. It catches up for `head_start` steps, then follower 2 stops.
fn lagging_follower(lag: Lag, stop: Stop, head_start: u32) {
    let context = format!("{lag:?} {stop:?} head_start={head_start}");
    let mut cluster = Cluster::new();
    cluster.transport.slow = vec![1];
    cluster.transport.lost = lag.lost;
    for body in 1..=lag.lagging {
        cluster.propose(0, body, &context);
    }
    assert_eq!(cluster.status(1).normal.unwrap().accepted, Prefix::GENESIS);
    cluster.transport.slow.clear();
    cluster.steps(head_start);
    cluster.stop(2, stop);
    cluster.propose(0, lag.lagging + 1, &context);
    cluster.wait_caught_up(1, &context);
    cluster.close();
}

/// Follower 1 cannot reserve receive memory, so its data lane holds the
/// first refused frame while follower 2 confirms `lagging` proposals. Then
/// follower 2 stops and the memory frees.
fn memory_blocked_follower(lagging: u8, stop: Stop) {
    let context = format!("lagging={lagging} {stop:?}");
    let mut cluster = Cluster::new();
    let domain = crate::memory::Domain::new(None, 4096).unwrap();
    let owner = domain
        .owner(crate::memory::Limits {
            bytes: 4096,
            buffers: 1,
            cache_bytes: 4096,
        })
        .unwrap();
    let blocked = futures::executor::block_on(owner.lease(4096)).unwrap();
    cluster.normal(1).bind_receive_owner(&owner).unwrap();
    for body in 1..=lagging {
        cluster.propose(0, body, &context);
    }
    assert_eq!(cluster.status(1).normal.unwrap().accepted, Prefix::GENESIS);
    assert!(
        !cluster.transport.lanes[1].is_empty(),
        "the lane holds data"
    );
    cluster.stop(2, stop);
    drop(blocked);
    cluster.propose(0, lagging + 1, &context);
    cluster.wait_caught_up(1, &context);
    cluster.close();
}

/// Follower 1 lags, then its links reset as follower 2 stops. The leader
/// applies the new session at once, follower 1 only after `delay` steps.
fn reconnecting_follower(lagging: u8, delay: u32) {
    let context = format!("lagging={lagging} delay={delay}");
    let mut cluster = Cluster::new();
    cluster.transport.slow = vec![1];
    for body in 1..=lagging {
        cluster.propose(0, body, &context);
    }
    cluster.stop(2, Stop::Disconnected);
    cluster.cut(1);
    cluster.transport.slow.clear();
    let fresh = LinkSessionId::from_bytes([90; 16]);
    cluster.connect(0, 1, fresh);
    cluster.steps(delay);
    cluster.connect(1, 0, fresh);
    cluster.propose(0, lagging + 1, &context);
    cluster.wait_caught_up(1, &context);
    cluster.close();
}

/// Cut the leader off `changes` times; each time the others elect a new
/// leader and the old one rejoins as a follower. The latest former leader
/// then misses `lagging` proposals, and the third broker stops.
fn former_leader(changes: u8, lagging: u8) {
    let context = format!("changes={changes} lagging={lagging}");
    let mut cluster = Cluster::new();
    cluster.propose(0, 1, &context);
    let mut former = 0;
    for change in 0..changes {
        former = cluster.leader().unwrap();
        let view = cluster.status(former).scope.view;
        cluster.cut(former);
        cluster.now += Duration::from_secs(3);
        let elected = cluster.run_until(|nodes| {
            leader(nodes).is_some_and(|leader| nodes[leader].status().scope.view > view)
        });
        assert!(
            elected,
            "{context}: change {change}: {:#?}",
            cluster.statuses()
        );
        let fresh = LinkSessionId::from_bytes([100 + change; 16]);
        for peer in (0..3).filter(|peer| *peer != former) {
            cluster.connect(former, peer, fresh);
            cluster.connect(peer, former, fresh);
        }
        cluster.wait_caught_up(former, &context);
    }
    let leader = cluster.leader().unwrap();
    let third = 3 - leader - former;
    cluster.transport.slow = vec![former];
    for body in 0..lagging {
        cluster.propose(leader, body + 2, &context);
    }
    cluster.transport.slow.clear();
    cluster.stop(third, Stop::Disconnected);
    cluster.propose(leader, lagging + 2, &context);
    cluster.wait_caught_up(former, &context);
    cluster.close();
}

/// Follower 1 misses `lagging` proposals. Then follower 2 stops and starts
/// again in quarantine, and its links come back after `reconnect` steps.
/// The pair confirms through follower 1 while follower 2 asks for donors.
fn recovering_peer(lagging: u8, reconnect: u32) {
    let context = format!("lagging={lagging} reconnect={reconnect}");
    let mut cluster = Cluster::new();
    cluster.transport.slow = vec![1];
    for body in 1..=lagging {
        cluster.propose(0, body, &context);
    }
    cluster.transport.slow.clear();
    cluster.cut(2);
    cluster.quarantine(2);
    cluster.steps(reconnect);
    let fresh = LinkSessionId::from_bytes([110; 16]);
    for peer in [0, 1] {
        cluster.connect(2, peer, fresh);
        cluster.connect(peer, 2, fresh);
    }
    cluster.propose(0, lagging + 1, &context);
    cluster.wait_caught_up(1, &context);
    let recovered = cluster.run_until(|nodes| matches!(nodes[2], Node::Normal(_)));
    assert!(recovered, "{context}: {:#?}", cluster.statuses());
    cluster.wait_caught_up(2, &context);
    cluster.close();
}

/// One actor of the group: serving, or rebuilding its copy from donors.
enum Node {
    Normal(Actor),
    Recovering(Box<ScheduledRecovery>),
}

impl Node {
    fn status(&self) -> ActorStatus {
        match self {
            Self::Normal(actor) => actor.status(),
            Self::Recovering(actor) => actor.status(),
        }
    }
}

/// Whether something asked for the next visit to an actor, as its shard
/// learns it.
pub(super) struct Mark(pub(super) AtomicBool);

impl Wake for Mark {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Broker transport: lossy PUB, PEER data held at the sender while its
/// receiver is slow, and one data lane per receiver. Like a shard's broker
/// data lane, a lane retries a refused frame before anything behind it.
#[derive(Default)]
struct Transport {
    /// Receivers that miss PUB copies and whose PEER data waits at the sender.
    slow: Vec<usize>,
    /// Drop PEER data to slow receivers instead of holding it.
    lost: bool,
    /// Actors that do not run.
    stopped: Vec<usize>,
    /// An actor whose messages get lost.
    mute: Option<usize>,
    /// Sends to a stopped actor find a full queue instead of vanishing.
    refusing: bool,
    /// What stopped actors were sent, with the receiver, for a test that
    /// speaks for them.
    unread: Option<Vec<(usize, Message)>>,
    /// Changes every offer of a checkpoint on its way.
    forge: Option<Forgery>,
    /// Messages that still arrive before one gets lost. The two that every
    /// heartbeat repeats do not count.
    loses: Option<u32>,
    /// Messages of this kind get lost.
    drops: Option<Opcode>,
    /// Every message on the control plane arrives twice.
    repeats: bool,
    /// The kind of every message sent, with its sender, if a test wants them.
    sent: Option<Vec<(usize, Opcode)>>,
    /// An actor that runs only when something wakes it.
    drowsy: Option<(usize, Arc<Mark>)>,
    /// Receivers whose data waits unread in their lanes.
    held: Vec<usize>,
    /// Chunks of history sent.
    served: u32,
    /// An actor that gets no history it asks for.
    starved: Option<usize>,
    /// Requests for history that the starved actor sent.
    unanswered: u32,
    lanes: [VecDeque<Message>; 3],
}

impl Transport {
    /// Ask for a visit to `actor`.
    fn wake(&self, actor: usize) {
        if let Some((_, mark)) = self.drowsy.as_ref().filter(|(at, _)| *at == actor) {
            mark.wake_by_ref();
        }
    }

    /// The waker for a visit to `actor`, unless it waits for one to call.
    fn visit(&self, actor: usize) -> Option<Waker> {
        let Some((_, mark)) = self.drowsy.as_ref().filter(|(at, _)| *at == actor) else {
            return Some(Waker::noop().clone());
        };
        (mark.0.swap(false, Ordering::Relaxed)).then(|| mark.clone().into())
    }

    fn step(&mut self, nodes: &mut [Node], now: Duration) {
        let mut control = Vec::new();
        for (from, node) in nodes.iter_mut().enumerate() {
            if self.stopped.contains(&from) {
                continue;
            }
            let Some(waker) = self.visit(from) else {
                continue;
            };
            let mut cx = std::task::Context::from_waker(&waker);
            match node {
                Node::Normal(actor) => {
                    actor.advance(now).unwrap();
                    let changed = {
                        let event = std::pin::pin!(actor.changed(now));
                        event.poll(&mut cx).map(Result::unwrap).is_ready()
                    };
                    let sent = actor
                        .flush(|message| self.route(from, message, &mut control))
                        .unwrap();
                    if changed || sent.advanced() {
                        self.wake(from);
                    }
                }
                Node::Recovering(actor) => {
                    actor
                        .poll_progress(&mut cx, now, |_, message| {
                            self.route(from, message, &mut control)
                        })
                        .unwrap();
                }
            }
        }
        for (to, message) in control {
            self.wake(to);
            match &mut nodes[to] {
                Node::Normal(actor) => actor.receive(&message, now).unwrap(),
                Node::Recovering(actor) => actor.receive(&message, now).unwrap(),
            }
        }
        for (to, lane) in self.lanes.iter_mut().enumerate() {
            if self.stopped.contains(&to) {
                lane.clear();
                continue;
            }
            if self.held.contains(&to) {
                continue;
            }
            while let Some(message) = lane.front() {
                // Recovery drops follower data, as the shard does.
                if let Node::Normal(actor) = &mut nodes[to]
                    && !actor.receive_data(message, now).unwrap()
                {
                    break;
                }
                lane.pop_front();
            }
        }
    }

    fn route(
        &mut self,
        from: usize,
        mut message: Message,
        control: &mut Vec<(usize, Message)>,
    ) -> Result<(), omq_tokio::TrySendError> {
        if self.mute == Some(from) {
            return Ok(());
        }
        let source = Bytes::from(vec![from as u8 + 1; 16]);
        let command = opcode(&message);
        if let Some(sent) = &mut self.sent {
            sent.push((from, command));
        }
        if self.drops == Some(command) {
            return Ok(());
        }
        if !matches!(command, Opcode::Commit | Opcode::PrepareOk)
            && let Some(left) = self.loses.as_mut()
        {
            let lost = *left == 0;
            self.loses = left.checked_sub(1);
            if lost {
                return Ok(());
            }
        }
        if command == Opcode::PreparePub {
            for (to, message) in route(from, message) {
                if !self.slow.contains(&to) && !self.stopped.contains(&to) {
                    self.lanes[to].push_back(message);
                }
            }
            return Ok(());
        }
        let to = usize::from(message.part_slice(0).unwrap()[0] - 1);
        if self.stopped.contains(&to) {
            if self.refusing {
                return Err(omq_tokio::TrySendError::Full(message));
            }
            if let Some(unread) = &mut self.unread {
                message.pop_front();
                unread.push((to, Message::with_prefix(source, message)));
            }
            return Ok(());
        }
        if command == Opcode::Ops && Some(to) == self.starved {
            return Ok(());
        }
        if let Some(forge) = (self.forge.as_ref()).filter(|_| command == Opcode::RecoveryState) {
            message = waiting_copy::forged(&message, 0, from, forge);
        }
        self.unanswered += u32::from(command == Opcode::FetchOps && Some(from) == self.starved);
        self.served += u32::from(command == Opcode::Ops);
        let data = command == Opcode::PrepareFlow;
        if data && self.slow.contains(&to) {
            return if self.lost {
                Ok(())
            } else {
                Err(omq_tokio::TrySendError::Full(message))
            };
        }
        message.pop_front();
        let message = Message::with_prefix(source, message);
        if data {
            self.lanes[to].push_back(message);
        } else {
            if self.repeats {
                control.push((to, message.clone()));
            }
            control.push((to, message));
        }
        Ok(())
    }
}

/// Three actors of group 0, each with its own proposal lane. Actor `n` is
/// node `n + 1`; the leader of view `v` is actor `v % 3`.
struct Cluster {
    controller: Controller,
    io: Local,
    nodes: Vec<Node>,
    lanes: Vec<ProposalSubmitter>,
    buffers: Vec<Option<ProposalBuffer>>,
    /// Current session of each actor's link to each peer.
    sessions: [[LinkSessionId; 3]; 3],
    transport: Transport,
    now: Duration,
    /// How often one of the actors started again.
    restarts: u64,
    /// Most segments of a journal that opens again.
    segments: usize,
    /// Bytes that the actors read from their stores.
    read: usize,
}

impl Cluster {
    fn new() -> Self {
        Self::with(Self::settings())
    }

    fn with(settings: ActorSettings) -> Self {
        let (mut controller, io) = setup();
        let mut nodes = Vec::new();
        let mut lanes = Vec::new();
        let mut buffers = Vec::new();
        for broker in 0..3 {
            let mut actor = configured_actor(&mut controller, &io, 0, broker, settings);
            lanes.push(actor.take_submitter().unwrap());
            buffers.push(Some(actor.lease_proposal_buffer().unwrap()));
            nodes.push(Node::Normal(Actor::new(actor)));
        }
        Self {
            controller,
            io,
            nodes,
            lanes,
            buffers,
            sessions: [actor_config().sessions; 3],
            transport: Transport::default(),
            now: Duration::ZERO,
            restarts: 0,
            segments: settings.segments,
            read: 0,
        }
    }

    /// Brokers run retention turns; a due turn drains the pipeline. A journal
    /// has room for many more segments than its leader needs, as in a broker.
    fn settings() -> ActorSettings {
        ActorSettings {
            retention_interval: Some(Duration::from_millis(1)),
            segments: 64,
            ..Default::default()
        }
    }

    fn normal(&mut self, actor: usize) -> &mut Actor {
        self.transport.wake(actor);
        match &mut self.nodes[actor] {
            Node::Normal(actor) => actor,
            Node::Recovering(_) => panic!("actor {actor} is recovering"),
        }
    }

    fn status(&self, actor: usize) -> ActorStatus {
        self.nodes[actor].status()
    }

    fn statuses(&self) -> Vec<ActorStatus> {
        self.nodes.iter().map(Node::status).collect()
    }

    fn steps(&mut self, count: u32) {
        for _ in 0..count {
            self.now += Duration::from_micros(100);
            self.transport.step(&mut self.nodes, self.now);
            for (job, _) in self.controller.jobs() {
                if let Some(Operation::Read { length, .. }) =
                    self.controller.operation(job).map(Operation::unprotected)
                {
                    self.read += length;
                }
            }
            settle(&mut self.controller, &[]);
            for node in &mut self.nodes {
                if let Node::Recovering(recovery) = node
                    && let Some(actor) = recovery.take_ready()
                {
                    *node = Node::Normal(actor);
                }
            }
        }
    }

    /// Step until `done`, for at most ten seconds of broker time.
    fn run_until(&mut self, mut done: impl FnMut(&[Node]) -> bool) -> bool {
        for _ in 0..100_000 {
            self.steps(1);
            if done(&self.nodes) {
                return true;
            }
        }
        false
    }

    /// Confirm one single-operation proposal through `leader`.
    fn propose(&mut self, leader: usize, body: u8, context: &str) {
        self.submit(leader, &format!("{context}: proposal {body}"), |buffer| {
            buffer
                .push(ozzy_journal::operation::OperationKind::Barrier, &[body; 16])
                .unwrap();
        });
    }

    /// Confirm the proposal `fill` writes through `leader`.
    fn submit(&mut self, leader: usize, context: &str, fill: impl FnOnce(&mut ProposalBuffer)) {
        let outcome = self.answer(leader, context, fill);
        assert!(
            matches!(outcome, ProposalOutcome::Committed { .. }),
            "{context}: {outcome:?}"
        );
    }

    /// What `leader` says to one proposal.
    fn answer(
        &mut self,
        leader: usize,
        context: &str,
        fill: impl FnOnce(&mut ProposalBuffer),
    ) -> ProposalOutcome {
        let mut buffer = self.buffers[leader].take().unwrap();
        buffer.clear();
        fill(&mut buffer);
        let mut pending = Box::pin(self.lanes[leader].try_submit(buffer).unwrap());
        let mut reply = None;
        self.run_until(|_| {
            if let Poll::Ready(result) = poll(pending.as_mut()) {
                reply = Some(result.unwrap());
            }
            reply.is_some()
        });
        let Some(reply) = reply else {
            panic!("{context} stalled: {:#?}", self.statuses());
        };
        self.buffers[leader] = Some(reply.buffer);
        reply.outcome
    }

    /// Wait until `actor` applied everything the leader applied.
    fn wait_caught_up(&mut self, actor: usize, context: &str) {
        let caught_up = self.run_until(|nodes| has_caught_up(nodes, actor));
        assert!(
            caught_up,
            "{context}: actor {actor} did not catch up: {:#?}",
            self.statuses()
        );
    }

    fn leader(&self) -> Option<usize> {
        leader(&self.nodes)
    }

    /// Give `to` the message that `encode` writes, as one from `from`.
    fn tell(
        &mut self,
        from: usize,
        to: usize,
        encode: impl FnOnce(NodeId, LinkSessionId, &mut [u8]) -> ControlEncoding,
    ) {
        let mut metadata = [0; 1024];
        let encoded = encode(node(from), self.sessions[to][from], &mut metadata);
        let message = Message::multipart([
            Bytes::copy_from_slice(node(from).as_bytes()),
            Bytes::copy_from_slice(&encoded.header),
            Bytes::copy_from_slice(&metadata[..encoded.metadata_bytes]),
            Bytes::new(),
        ]);
        let now = self.now;
        self.normal(to).receive(&message, now).unwrap();
    }

    /// Stop `actor` for good.
    fn stop(&mut self, actor: usize, stop: Stop) {
        self.transport.stopped.push(actor);
        self.transport.refusing = stop == Stop::Refusing;
        if stop == Stop::Disconnected {
            self.cut(actor);
        }
    }

    /// Close every link of `actor` on both ends.
    fn cut(&mut self, actor: usize) {
        for peer in (0..3).filter(|peer| *peer != actor) {
            self.disconnect(actor, peer);
            self.disconnect(peer, actor);
        }
    }

    fn disconnect(&mut self, actor: usize, peer: usize) {
        let session = std::mem::replace(
            &mut self.sessions[actor][peer],
            LinkSessionId::from_bytes([0; 16]),
        );
        let now = self.now;
        match &mut self.nodes[actor] {
            Node::Normal(node) => node.disconnect_session(self::node(peer), session, now),
            Node::Recovering(node) => node.disconnect_session(self::node(peer), session, now),
        }
        .unwrap();
    }

    /// Apply a newly established link session on `actor`'s end only.
    fn connect(&mut self, actor: usize, peer: usize, session: LinkSessionId) {
        let old = std::mem::replace(&mut self.sessions[actor][peer], session);
        let now = self.now;
        match &mut self.nodes[actor] {
            Node::Normal(node) => node.replace_session(self::node(peer), old, session, now),
            Node::Recovering(node) => node.replace_session(self::node(peer), old, session, now),
        }
        .unwrap();
    }

    fn close(mut self) {
        for node in std::mem::take(&mut self.nodes) {
            match node {
                Node::Normal(actor) => close(&mut self.controller, actor),
                Node::Recovering(recovery) => {
                    let mut closing = std::pin::pin!(recovery.shutdown());
                    let mut closed = false;
                    for _ in 0..10000 {
                        if let Poll::Ready(result) = poll(closing.as_mut()) {
                            result.unwrap();
                            closed = true;
                            break;
                        }
                        settle(&mut self.controller, &[]);
                    }
                    assert!(closed, "recovery shutdown did not drain");
                }
            }
        }
    }
}

/// Whether `actor` applied everything the leader applied.
fn has_caught_up(nodes: &[Node], actor: usize) -> bool {
    leader(nodes).is_some_and(|leader| {
        let target = nodes[leader].status();
        let status = nodes[actor].status();
        status.scope == target.scope
            && status.application_ready
            && status.normal.map(|normal| normal.applied)
                == target.normal.map(|normal| normal.applied)
    })
}

/// The ready primary in the newest view. A cut-off old leader can still
/// report itself ready in its old view.
fn leader(nodes: &[Node]) -> Option<usize> {
    nodes
        .iter()
        .map(Node::status)
        .enumerate()
        .filter(|(_, status)| {
            status.application_ready
                && status
                    .normal
                    .is_some_and(|normal| normal.backups.is_some() && normal.ready_for_appends)
        })
        .max_by_key(|(_, status)| status.scope.view)
        .map(|(index, _)| index)
}

fn node(actor: usize) -> NodeId {
    NodeId::from_bytes([actor as u8 + 1; 16])
}
