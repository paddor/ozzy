//! Dispatcher side of bounded shard command lanes.

use super::{Port, ProgressError, Watch, retention::Capacity, wire};
use crate::{
    dispatch::{self, Budget, Budgets, Class},
    frontend::{
        ReplyError, Service, SetupError,
        inproc::{self, Inbox},
        publication::Audience,
    },
    signal::CloseSignal,
};
use omq_tokio::{Message, Options, TrySendError};
use ozzy_proto::NodeId;
use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Waker},
    time::Duration,
};

type Wait = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Shard commands one turn processes before the dispatcher looks at its
/// other work.
const TURN_COMMANDS: usize = 16;

/// A completion that its lane had no room for.
struct Parked {
    message: Message,
    wait: Wait,
}
impl std::fmt::Debug for Parked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Parked")
            .field("message", &self.message)
            .finish_non_exhaustive()
    }
}

/// The dispatcher's end of one shard's port.
#[derive(Debug)]
pub(in crate::frontend) struct Mailbox {
    /// The data lane, then the control lane. Commands come in, and their
    /// completions go back on the same one.
    lanes: [Inbox; 2],
    /// By lane. No further command is taken from a lane until this one left.
    parked: [Option<Parked>; 2],
    closed: CloseSignal,
    /// Every command of the port carries it.
    incarnation: ozzy_proto::RequestId,
    /// The lane to look at first, so that neither starves the other.
    next_lane: usize,
    _context: omq_tokio::Context,
}
impl Drop for Mailbox {
    fn drop(&mut self) {
        self.closed.close();
    }
}

/// The mailboxes of the shards' command ports, which the dispatcher polls
/// in turn. Ports are never removed.
#[derive(Debug, Default)]
pub(in crate::frontend) struct Mailboxes {
    by_shard: BTreeMap<u32, Mailbox>,
    /// The shard polled last.
    turn: Option<u32>,
}

impl Mailboxes {
    /// The mailbox after the one polled last, which becomes the last.
    fn next(&mut self) -> Option<(u32, &mut Mailbox)> {
        let (shard, mailbox) = crate::turn::after_mut(&mut self.by_shard, self.turn)?;
        self.turn = Some(shard);
        Some((shard, mailbox))
    }
}

impl Mailbox {
    fn send(&mut self, index: usize, message: Message) -> Result<(), dispatch::Error> {
        let socket = &self.lanes[index].socket;
        match socket.try_send(message) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(message)) => {
                let socket = socket.clone_shared();
                let probe = message.clone();
                self.parked[index] = Some(Parked {
                    message,
                    wait: Box::pin(async move { socket.wait_send_progress_for(&probe).await }),
                });
                Ok(())
            }
            Err(_) => Err(dispatch::Error::Closed),
        }
    }

    /// The next command, of the control lane only if `control`.
    fn receive(
        &mut self,
        control: bool,
    ) -> Result<Option<(usize, wire::Incoming)>, dispatch::Error> {
        if self.closed.is_closed() {
            return Ok(None);
        }
        for _ in 0..2 {
            let index = self.next_lane;
            self.next_lane ^= 1;
            if let Some(parked) = self.parked[index].take() {
                self.send(index, parked.message)?;
            }
            if self.parked[index].is_some() || (control && index == 0) {
                continue;
            }
            match self.lanes[index].try_recv() {
                Ok(message) => {
                    let class = if index == 0 {
                        Class::Data
                    } else {
                        Class::Control
                    };
                    return wire::decode(message, self.incarnation, class)
                        .map(|input| Some((index, input)))
                        .map_err(|_| dispatch::Error::Invalid);
                }
                Err(omq_tokio::Error::WouldBlock) => {}
                Err(_) => return Err(dispatch::Error::Closed),
            }
        }
        Ok(None)
    }

    /// Whether [`Self::receive`] has something to do.
    fn poll_ready(
        &mut self,
        control: bool,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), omq_tokio::Error>> {
        if self.closed.is_closed() {
            return Poll::Pending;
        }
        for index in [1, 0] {
            if let Some(parked) = &mut self.parked[index] {
                if parked.wait.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(Ok(()));
                }
            } else if (index == 1 || !control)
                && let Poll::Ready(result) = self.lanes[index].poll_ready(cx)
            {
                return Poll::Ready(result);
            }
        }
        Poll::Pending
    }
}

/// Shard port setup failed before publishing the port.
#[derive(Debug, thiserror::Error)]
pub enum PortSetupError {
    /// Configured shard or owner-local budgets are invalid.
    #[error(transparent)]
    Configuration(#[from] SetupError),
    /// Broker-local OMQ socket creation failed.
    #[error(transparent)]
    Transport(#[from] omq_tokio::Error),
}

impl Service {
    /// Create on the dispatcher's OMQ context, then move to this configured
    /// shard. One port per shard; reconnects cannot multiply local capacity.
    pub fn port(
        &mut self,
        context: &omq_tokio::Context,
        shard: u32,
        capacity: Budgets,
    ) -> Result<Port, PortSetupError> {
        self.make_port(context, shard, capacity, None)
    }

    /// Reserve publication capacity inside the outgoing data allowance. Data
    /// and control use separate inproc sockets; PUB aliases retain their own
    /// allowance until final release, without consuming reply capacity.
    pub fn port_with_publications(
        &mut self,
        context: &omq_tokio::Context,
        shard: u32,
        capacity: Budgets,
        publications: Budget,
    ) -> Result<Port, PortSetupError> {
        self.make_port(context, shard, capacity, Some(publications))
    }

    fn make_port(
        &mut self,
        context: &omq_tokio::Context,
        shard: u32,
        capacity: Budgets,
        publications: Option<Budget>,
    ) -> Result<Port, PortSetupError> {
        if !self.dispatcher.routes.shards.contains(&shard)
            || self.ports.by_shard.contains_key(&shard)
        {
            return Err(SetupError::Destination.into());
        }
        if context.io_threads() == 0 {
            return Err(SetupError::Limits.into());
        }
        let limits = outgoing_limits(capacity, publications)?;
        let return_slots = limits
            .iter()
            .try_fold(0usize, |sum, limit| {
                sum.checked_add(limit.queue_slots)?
                    .checked_add(limit.retained_messages)
            })
            .ok_or(SetupError::Limits)?;
        let pairs = [
            capacity_lane(context, limits, Class::Data)?,
            capacity_lane(context, limits, Class::Control)?,
        ];
        let capacity = Capacity::new(limits, return_slots);
        let [(data, data_in), (control, control_in)] = pairs;
        let incarnation = ozzy_proto::RequestId::new();
        let watch = Arc::new(Watch::default());
        self.ports.by_shard.insert(
            shard,
            Mailbox {
                lanes: [Inbox::new(data_in), Inbox::new(control_in)],
                parked: [None, None],
                closed: capacity.closed.clone(),
                incarnation,
                next_lane: 1,
                _context: context.clone(),
            },
        );
        Ok(Port {
            lanes: [Inbox::new(data), Inbox::new(control)],
            capacity,
            requests: std::collections::BTreeMap::new(),
            incarnation,
            next_id: 1,
            watcher: Waker::from(watch.clone()),
            watch,
            watched: 0,
            refused: false,
            wanting: false,
            _context: context.clone(),
        })
    }

    /// Process one command. Rotate shards and classes after every bounded turn;
    /// a parked data completion leaves control and other shards runnable. The
    /// data lanes rest while a publication for readers waits: what a shard put
    /// behind it must not overtake it.
    pub fn poll_command(&mut self) -> Result<bool, dispatch::Error> {
        let publishing = self.publications.waiting() == Some(Audience::Readers);
        let Some((shard, port)) = self.ports.next() else {
            return Ok(false);
        };
        let Some((index, incoming)) = port.receive(publishing)? else {
            return Ok(false);
        };
        crate::profiling::event(crate::profiling::Event::DispatcherCommand);
        let Some(status) = self.apply_command(shard, incoming.action) else {
            return Ok(true);
        };
        let completion =
            Message::with_prefix(incoming.identity, wire::completion(incoming.key, status));
        // Ports are never removed, so a missing one means the shard closed.
        self.ports
            .by_shard
            .get_mut(&shard)
            .ok_or(dispatch::Error::Closed)?
            .send(index, completion)?;
        Ok(true)
    }

    /// The outcome its shard waits for, if it waits for one.
    fn apply_command(&mut self, shard: u32, action: wire::Action) -> Option<wire::Status> {
        Some(match action {
            wire::Action::Reply(class, message, sequence) => {
                wire::Status::Reply(self.reply_in_order(shard, class, sequence, message))
            }
            wire::Action::Publication(message) => {
                // A leader change makes a queued one stale. PEER repairs it.
                let _ = self.publish(shard, message);
                return None;
            }
            wire::Action::Route(route) => {
                let result = if self
                    .dispatcher
                    .routes
                    .partitions
                    .get(&route.group)
                    .is_some_and(|placement| {
                        placement.shard == shard && placement.partition == route.partition
                    }) {
                    match self.publish_route(&route) {
                        Ok(false) => wire::RouteStatus::Unchanged,
                        Ok(true) => wire::RouteStatus::Changed,
                        Err(_) => wire::RouteStatus::Watch,
                    }
                } else {
                    wire::RouteStatus::Destination
                };
                wire::Status::Route(result)
            }
            wire::Action::Install(page, route) => {
                let routes = &mut self.dispatcher.routes;
                wire::Status::Install(self.directory.install(routes, shard, &page, &route))
            }
            wire::Action::Withdraw(group, partition) => {
                let routes = &mut self.dispatcher.routes;
                wire::Status::Install(self.directory.withdraw(routes, shard, group, partition))
            }
        })
    }

    /// Admit one shard's replies to a destination class in sequence order. A
    /// reply refused for capacity holds that destination's later sequences
    /// until the shard re-submits it, so a retry is never overtaken by a reply
    /// the shard produced after it.
    fn reply_in_order(
        &mut self,
        shard: u32,
        class: Class,
        sequence: u64,
        message: Message,
    ) -> Result<(), ReplyError> {
        let Some(peer) = message
            .part_slice(0)
            .and_then(|bytes| bytes.try_into().ok())
            .map(NodeId::from_bytes)
        else {
            return self.try_reply(class, message).map_err(|(error, _)| error);
        };
        let key = (shard, peer, class);
        if let Some(&refused) = self.refused_replies.get(&key)
            && sequence > refused
        {
            if self.dispatcher.peers.contains_key(&peer) {
                crate::profiling::event(crate::profiling::Event::DispatcherReplyHeld);
                return Err(ReplyError::Full);
            }
            self.refused_replies.remove(&key);
        }
        match self.try_reply(class, message) {
            Ok(()) => {
                if self.refused_replies.get(&key) == Some(&sequence) {
                    self.refused_replies.remove(&key);
                }
                Ok(())
            }
            Err((ReplyError::Full, _)) => {
                self.refused_replies
                    .entry(key)
                    .and_modify(|refused| *refused = (*refused).min(sequence))
                    .or_insert(sequence);
                Err(ReplyError::Full)
            }
            Err((error, _)) => {
                // The shard drops this reply, so nothing waits behind it.
                if self.refused_replies.get(&key) == Some(&sequence) {
                    self.refused_replies.remove(&key);
                }
                Err(error)
            }
        }
    }

    /// Wait for shard commands or network socket progress. Canceling preserves
    /// accepted commands, registered inproc receives, and parked completions.
    /// The caller routes and waits for destinations. An unsent message stays as
    /// it is, within the bounds of its class.
    pub async fn progress_with(
        &mut self,
        send: impl FnMut(Message) -> Result<(), TrySendError>,
        wait: impl FnMut(Message) -> Pin<Box<dyn Future<Output = ()>>>,
    ) -> Result<(), ProgressError> {
        let (mut send, mut wait) = (send, wait);
        // Observe send progress for refused destinations, then transmit one
        // queued frame before admitting another command. A command that
        // finds its destination queue full is refused and retried, so
        // admitting commands first starves the queues they wait on.
        self.watch_blocked(&mut wait);
        let mut moved =
            std::future::poll_fn(|cx| Poll::Ready(self.poll_blocked(cx, &mut send))).await?;
        for _ in 0..TURN_COMMANDS {
            moved |= self.has_pending() && self.flush_turn(&mut send).await?;
            let mut admitted = false;
            for index in 0..self.ports.by_shard.len() {
                if self.poll_command()? {
                    admitted = true;
                    break;
                }
                if index % 64 == 63 {
                    tokio::task::yield_now().await;
                }
            }
            moved |= admitted;
            // The caller sends publications next. One for followers goes at
            // once: writes wait for it. One for readers goes to each of them,
            // so control replies that are ready leave first.
            if !admitted || self.publications.waiting() == Some(Audience::Followers) {
                break;
            }
        }
        if moved || self.poll_watch()? {
            return Ok(());
        }
        self.watch_blocked(&mut wait);
        let mut replies = self.reply_progress(&mut wait).await;
        std::future::poll_fn(|cx| {
            if let Poll::Ready(result) = replies.poll_ready(self, cx, &mut send, &mut wait) {
                return Poll::Ready(result);
            }
            // The caller waits until the publication can go.
            let publishing = self.publications.waiting() == Some(Audience::Readers);
            for mailbox in self.ports.by_shard.values_mut() {
                if let Poll::Ready(result) = mailbox.poll_ready(publishing, cx) {
                    return Poll::Ready(result);
                }
            }
            Poll::Pending
        })
        .await?;
        Ok(())
    }
}

/// The sockets of one class, with a queue for every command its budgets let
/// in. Publications go through the data lane, in order with data replies.
fn capacity_lane(
    context: &omq_tokio::Context,
    limits: [Budget; 3],
    class: Class,
) -> Result<(omq_tokio::Socket, omq_tokio::Socket), PortSetupError> {
    let buckets: &[usize] = match class {
        Class::Data => &[0, 2],
        Class::Control => &[1],
    };
    let slots = buckets
        .iter()
        .try_fold(0usize, |sum, &index| {
            sum.checked_add(
                limits[index]
                    .queue_slots
                    .max(limits[index].retained_messages),
            )
        })
        .filter(|&slots| slots > 0 && slots <= 65536)
        .ok_or(SetupError::Limits)?;
    let bytes = buckets
        .iter()
        .map(|&index| limits[index].bytes)
        .max()
        .unwrap_or(0);
    let options = Options::default()
        .send_hwm(slots as u32)
        .recv_hwm(slots as u32)
        .max_message_size(bytes)
        .linger(Duration::ZERO);
    Ok(inproc::pair(context, options)?)
}

/// The budgets of data replies, control replies, and publications, in this
/// order. What publications get is taken from the data budget.
fn outgoing_limits(
    capacity: Budgets,
    publications: Option<Budget>,
) -> Result<[Budget; 3], SetupError> {
    if capacity.control.bytes < super::COMMAND_BYTES {
        return Err(SetupError::Limits);
    }
    let mut replies = capacity;
    if let Some(publications) = publications {
        if publications.queue_slots == 0
            || publications.retained_messages == 0
            || publications.bytes < super::COMMAND_BYTES
            || publications.queue_slots >= capacity.data.queue_slots
            || publications.retained_messages >= capacity.data.retained_messages
            || publications.bytes >= capacity.data.bytes
        {
            return Err(SetupError::Limits);
        }
        replies.data.queue_slots -= publications.queue_slots;
        replies.data.retained_messages -= publications.retained_messages;
        replies.data.bytes -= publications.bytes;
    }
    if ![replies.data, replies.control]
        .into_iter()
        .all(super::valid_budget)
    {
        return Err(SetupError::Limits);
    }
    Ok([
        replies.data,
        replies.control,
        publications.unwrap_or_default(),
    ])
}
