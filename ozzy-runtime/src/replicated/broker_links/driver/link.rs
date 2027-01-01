//! One broker's link state: handshake, session, and in-flight requests.

use std::{
    collections::{BTreeMap, btree_map},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use omq_tokio::{IdentitySocket, Message, TrySendError};
use ozzy_proto::{
    Envelope, EnvelopeLimits, LinkSessionId, NodeId, Opcode, Packet, RequestId, handshake, nack,
    reader,
};
use tokio::sync::{mpsc, oneshot};

use super::super::{
    BrokerLinkError, Established, LinkSessions, OwnerClock, Peer, Shared, Startup, readers,
};
use super::body::{group_rejection, progress_rejection, reader_rejection};
use super::{Body, Command, Lease, Local, Reply, TURN, packet, track};

mod reply;

/// A command that waits for a session or for room in the socket.
#[derive(Debug)]
struct Waiting {
    command: Command,
    /// Its request as encoded for the current session, once the socket did not
    /// take it. Losing that session fails the command.
    frame: Option<Message>,
}

/// A sent command that waits for its reply on `session`.
#[derive(Debug)]
struct Active {
    command: Command,
    session: LinkSessionId,
}

/// The handshake a link without a session repeats.
#[derive(Debug)]
pub(super) struct Hello {
    /// How long a HELLO waits for its answer before the next.
    retry: Duration,
    /// When the next HELLO goes out.
    pub(super) next: Duration,
    /// The handshake frame waiting to be sent.
    pub(super) handshake: Option<Message>,
    /// The protocol version that the broker refused the last HELLO with, as it
    /// speaks no other.
    pub(super) refused: Option<u8>,
}

/// Correlated requests on a link: the one waiting for room to be sent, the
/// sent ones awaiting replies, and the metadata buffer they encode into.
#[derive(Debug)]
struct Requests {
    sending: Option<Waiting>,
    active: BTreeMap<RequestId, Active>,
    metadata: Vec<u8>,
    /// How long a request may take.
    timeout: Duration,
}

/// The control traffic with one broker. The driver owns it, receives for it,
/// and has it send within its turns.
pub(in crate::replicated::broker_links) struct LinkState {
    /// The control socket that the links to all brokers share.
    pub(super) socket: Arc<IdentitySocket>,
    pub(super) input: mpsc::Receiver<Command>,
    pub(super) peer: Arc<Peer>,
    pub(super) shared: Arc<Shared>,
    pub(super) remote: NodeId,
    pub(super) limits: EnvelopeLimits,
    pub(super) clock: OwnerClock,
    pub(super) hello: Hello,
    /// The connection the socket reported last, `None` while there is none.
    pub(super) connection: Option<u64>,
    /// The socket knows no connection to the broker: the driver waits for one,
    /// not for room in the socket.
    pub(super) missing_route: bool,
    requests: Requests,
    /// Doorbell generation captured before this link last read its commands.
    doorbell: u64,
    pub(super) watches: super::super::routing::Watcher,
    pub(super) appends: super::super::append::Owner,
}

impl LinkState {
    /// The link to `remote`. Callers queue commands through `peer`; this
    /// link reads them from `input`.
    pub(in crate::replicated::broker_links) fn new(
        startup: &Startup,
        remote: NodeId,
        peer: Arc<Peer>,
        input: mpsc::Receiver<Command>,
    ) -> Self {
        let (config, shared) = (&startup.config, &startup.shared);
        Self {
            clock: shared.clock.clone(),
            appends: shared.appends.owner(),
            watches: super::super::routing::Watcher::new(shared.clone(), remote, config),
            socket: startup.control.clone(),
            input,
            peer,
            shared: shared.clone(),
            remote,
            limits: config.parameters.receive.envelope,
            hello: Hello {
                retry: config.retry_interval,
                next: Duration::ZERO,
                handshake: None,
                refused: None,
            },
            connection: None,
            missing_route: false,
            requests: Requests {
                sending: None,
                active: BTreeMap::new(),
                metadata: Vec::with_capacity(config.parameters.receive.envelope.max_metadata_bytes),
                timeout: config.request_timeout,
            },
            doorbell: 0,
        }
    }

    /// One turn: expire requests, then send what the socket takes, in this
    /// order: a HELLO while there is no session, a routing watch, and at most
    /// `TURN` commands. `true` when more may be ready.
    pub(super) fn progress(
        &mut self,
        local: &mut Local,
        now: Duration,
    ) -> Result<bool, BrokerLinkError> {
        self.doorbell = self.peer.doorbell.generation();
        self.expire(now);
        let mut full = self.watches.progress(now, self.link(), &local.routing)?;
        if self.link().is_none() && now >= self.hello.next {
            self.hello.handshake = Some(Message::with_prefix(
                Bytes::copy_from_slice(self.remote.as_bytes()),
                Message::multipart(local.sessions.start(self.remote)?),
            ));
            self.hello.next = now.saturating_add(self.hello.retry);
        }
        self.flush_handshake()?;
        self.flush_watch()?;
        for index in 0..TURN {
            if self.requests.sending.is_none() {
                match self.input.try_recv() {
                    Ok(command) => {
                        self.requests.sending = Some(Waiting {
                            command,
                            frame: None,
                        });
                    }
                    Err(_) => break,
                }
            }
            if !self.send(now, &local.readers)? {
                break;
            }
            full |= index + 1 == TURN;
        }
        Ok(full)
    }

    /// Wait for a queued or abandoned command, or freed watch capacity.
    pub(super) async fn ready(&self) {
        tokio::select! {
            () = self.peer.doorbell.changed_after(self.doorbell) => {}
            () = self.watches.capacity_ready() => {}
        }
    }

    pub(super) fn deadline(&self) -> Option<Duration> {
        self.requests
            .active
            .values()
            .map(|active| active.command.deadline)
            .chain(
                self.requests
                    .sending
                    .iter()
                    .map(|waiting| waiting.command.deadline),
            )
            .chain(self.link().is_none().then_some(self.hello.next))
            .chain(self.watches.deadline())
            .min()
    }

    /// A frame the socket had no room for, to wait for room with.
    pub(super) fn frame(&self) -> Option<&Message> {
        self.hello
            .handshake
            .as_ref()
            .or_else(|| {
                self.requests
                    .sending
                    .as_ref()
                    .and_then(|waiting| waiting.frame.as_ref())
            })
            .or_else(|| self.watches.frame())
    }

    /// Adopt the connection the socket reports: a new one fences the old
    /// sessions as a handshake or teardown does.
    pub(super) fn resynchronize(&mut self, sessions: &mut LinkSessions, live: Option<u64>) {
        if self.connection == live {
            return;
        }
        if self.connection.is_some() {
            self.fence(sessions);
        }
        self.connection = live;
        if live.is_some() {
            self.missing_route = false;
        }
    }

    /// Fail every request and admit no more once the owner stops.
    pub(super) fn close(&mut self, sessions: &mut LinkSessions) {
        self.fence(sessions);
        self.requests.sending = None;
        self.peer.slots.close();
    }

    /// End the session with its connection, and start over with a HELLO.
    fn fence(&mut self, sessions: &mut LinkSessions) {
        sessions.disconnect(self.remote);
        self.replace(None);
        self.hello.handshake = None;
        self.hello.refused = None;
        self.hello.next = Duration::ZERO;
        self.missing_route = true;
        self.shared.changed.notify_changed();
    }

    /// The live link as this driver last installed it.
    fn link(&self) -> Option<Established> {
        self.peer.link()
    }

    pub(super) fn session(&self) -> Option<LinkSessionId> {
        self.link().map(|link| link.session)
    }

    /// Fence appends and watches of the old session, publish `link`, then fail
    /// every request bound to the old session, including a framed one. A
    /// caller woken by that failure already sees `link`.
    fn replace(&mut self, link: Option<Established>) {
        self.appends.fence(self.remote);
        self.watches.fence();
        self.peer.install(link);
        for (_, active) in std::mem::take(&mut self.requests.active) {
            let _ = active.command.reply.send(Err(BrokerLinkError::Session));
        }
        if let Some(waiting) = self
            .requests
            .sending
            .take_if(|waiting| waiting.frame.is_some())
        {
            let _ = waiting.command.reply.send(Err(BrokerLinkError::Session));
        }
    }

    /// Drop requests past their deadline, and sent ones that nobody waits for
    /// any more. A late reply to them finds no request.
    pub(super) fn expire(&mut self, now: Duration) {
        let expired = self.requests.active.extract_if(.., |_, active| {
            active.command.deadline <= now || active.command.reply.is_closed()
        });
        for (_, active) in expired {
            let _ = active.command.reply.send(Err(BrokerLinkError::Timeout));
        }
        if let Some(waiting) = self
            .requests
            .sending
            .take_if(|waiting| waiting.command.deadline <= now)
        {
            let _ = waiting.command.reply.send(Err(BrokerLinkError::Timeout));
        }
    }

    pub(super) fn flush_handshake(&mut self) -> Result<(), BrokerLinkError> {
        if let Some(frame) = self.hello.handshake.clone()
            && self.try_send(frame)?
        {
            self.hello.handshake = None;
        }
        Ok(())
    }

    pub(super) fn flush_watch(&mut self) -> Result<(), BrokerLinkError> {
        if let Some(frame) = self.watches.frame().cloned()
            && self.try_send(frame)?
        {
            self.watches.sent();
        }
        Ok(())
    }

    /// Whether the frame was sent. Full and unroutable destinations wait.
    fn try_send(&mut self, frame: Message) -> Result<bool, BrokerLinkError> {
        match crate::transport::try_send_peer(&self.socket, frame) {
            Ok(()) => {
                self.missing_route = false;
                Ok(true)
            }
            Err(TrySendError::Full(_)) => {
                self.missing_route = false;
                Ok(false)
            }
            Err(TrySendError::Error(omq_tokio::Error::Unroutable)) => {
                self.missing_route = true;
                Ok(false)
            }
            Err(TrySendError::Error(error)) => Err(error.into()),
            Err(TrySendError::Closed) => Err(BrokerLinkError::Closed),
        }
    }

    /// Cancel the replay `reader` selected here. It keeps its queue and its
    /// place among the live topic's readers, and subscribes again from its
    /// position once it is read. Returns when the request expires, or `None`
    /// if there was no room for one.
    pub(super) fn end_replay(
        &self,
        reader: &readers::Inbox,
        now: Duration,
    ) -> Result<Option<Duration>, BrokerLinkError> {
        let selected = reader.selected();
        let Some((_, session, selected)) = selected.filter(|it| it.0 == self.remote) else {
            return Ok(None);
        };
        let Ok(permit) = self.peer.slots.clone().try_acquire_owned() else {
            return Ok(None);
        };
        let deadline = now.saturating_add(self.requests.timeout);
        let (reply, received) = oneshot::channel();
        let command = Command {
            body: Body::Unsubscribe {
                session,
                unsubscribe: reader::Unsubscribe {
                    selected,
                    cancel: reader::Cancel::Replay,
                },
            },
            id: self.shared.next_request()?,
            deadline,
            lease: Arc::new(Lease { _permit: permit }),
            reply,
        };
        if self.peer.sender.try_send(command).is_err() {
            return Ok(None);
        }
        // A request nobody observes is not sent.
        tokio::task::spawn_local(received);
        Ok(Some(deadline))
    }

    /// Send the waiting command, or answer it when it cannot be sent any more.
    /// `false` while it has to wait, and when there is none.
    pub(super) fn send(
        &mut self,
        now: Duration,
        readers: &readers::Registry,
    ) -> Result<bool, BrokerLinkError> {
        let Some(mut waiting) = self.requests.sending.take() else {
            return Ok(false);
        };
        if waiting.command.reply.is_closed() || waiting.command.deadline <= now {
            // Dropping the reply unanswered would tell the caller that the
            // link closed, which it does not retry.
            let _ = waiting.command.reply.send(Err(BrokerLinkError::Timeout));
            return Ok(true);
        }
        let link = self.link();
        if let Body::Unsubscribe {
            session: expected, ..
        } = &waiting.command.body
            && link.map(|link| link.session) != Some(*expected)
        {
            // The broker already fenced this subscription with its old link.
            // A queued cancellation must never wait for or use another session.
            let _ = waiting.command.reply.send(Err(BrokerLinkError::Session));
            return Ok(true);
        }
        let Some(link) = link else {
            self.requests.sending = Some(waiting);
            return Ok(false);
        };
        let frame = if let Some(frame) = waiting.frame.take() {
            frame
        } else {
            match self.encode(&waiting.command, link.session, link.send.envelope) {
                Ok(frame) => frame,
                Err(error) => {
                    let _ = waiting.command.reply.send(Err(error));
                    return Ok(true);
                }
            }
        };
        let sent = self.try_send(frame.clone());
        if let Ok(true) = sent {
            self.activate(waiting.command, link.session, readers);
        } else {
            waiting.frame = Some(frame);
            self.requests.sending = Some(waiting);
        }
        sent
    }

    /// One request frame for this session, charged to the command's lease.
    fn encode(
        &mut self,
        command: &Command,
        session: LinkSessionId,
        limits: EnvelopeLimits,
    ) -> Result<Message, BrokerLinkError> {
        let header = command.body.encode(
            Envelope {
                opcode: command.body.opcodes().0,
                response: false,
                request_id: Some(command.id),
                sender: self.shared.local,
                session: Some(session),
            },
            &mut self.requests.metadata,
            limits,
        )?;
        Ok(track(
            &crate::native_frames::message(
                self.remote.as_bytes(),
                header,
                &self.requests.metadata,
                Bytes::new(),
            ),
            &command.lease,
            false,
        ))
    }

    /// Track a sent request until its response, timeout, or session loss.
    fn activate(&mut self, command: Command, session: LinkSessionId, readers: &readers::Registry) {
        match &command.body {
            Body::Subscribe { subscribe, .. } => {
                let sent = readers::Sent {
                    broker: self.remote,
                    session,
                    request: command.id,
                };
                readers.select(sent, subscribe);
            }
            Body::Unsubscribe { unsubscribe, .. } => readers.unselect(unsubscribe),
            _ => {}
        }
        self.requests
            .active
            .insert(command.id, Active { command, session });
    }
}
