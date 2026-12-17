//! A PEER client of the admin endpoint of the gateway's broker, which
//! lists, creates, and deletes topics. The requests of every connection
//! share one socket. Whichever request waits receives for all of them, so
//! no task runs beside the requests.

use bytes::Bytes;
use omq_tokio::{IdentitySocket, Message, Options, SocketType};
use ozzy::Context;
use ozzy_proto::admin::{self, Reply, Request};
use std::cell::{Cell, RefCell};
use std::{collections::BTreeMap, time::Duration};
use tokio::sync::{Mutex, Notify};
use tokio::time::Instant;

/// Requests that wait for a reply at once.
const WAITING: usize = 64;

/// Largest reply taken: a Topics reply lists every topic.
const MAX_REPLY: usize = 16 << 20;

/// Why an admin request got no reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unanswered {
    /// The broker is not connected, or takes no more requests now.
    Unreachable,
    /// As many requests wait as may.
    Busy,
    /// No reply came in time. The request may still take effect.
    TimedOut,
    /// The request does not encode.
    Invalid,
}

/// The admin endpoint's client.
#[derive(Debug)]
pub struct Admin {
    socket: IdentitySocket,
    /// The broker's routing identity, once its handshake finished.
    broker: RefCell<Option<Bytes>>,
    next: Cell<u64>,
    /// Each waiting request's ID, with its reply once it arrived.
    waiting: RefCell<BTreeMap<u64, Option<Reply>>>,
    /// The turn to receive for every waiting request.
    receiving: Mutex<()>,
    /// Wakes the waiting requests after a reply arrived.
    arrived: Notify,
}

impl Admin {
    /// Connect to `endpoint`. OMQ reconnects in the background, so a
    /// broker that starts later is found by a later request.
    ///
    /// # Errors
    ///
    /// Fails when the endpoint is not one OMQ can connect to.
    pub async fn connect(context: &Context, endpoint: &str) -> Result<Self, omq_tokio::Error> {
        let options = Options::default()
            .max_message_size(MAX_REPLY)
            .router_mandatory(true)
            .linger(Duration::ZERO);
        let socket = context.socket(SocketType::Peer, options);
        socket.connect(endpoint).await?;
        Ok(Self {
            socket: socket.identity_routing()?,
            broker: RefCell::new(None),
            next: Cell::new(0),
            waiting: RefCell::new(BTreeMap::new()),
            receiving: Mutex::new(()),
            arrived: Notify::new(),
        })
    }

    /// Send `request` and wait for its reply until `deadline`. Cancel
    /// safe: a dropped call leaves nothing behind.
    pub async fn ask(&self, request: &Request, deadline: Instant) -> Result<Reply, Unanswered> {
        if self.waiting.borrow().len() >= WAITING {
            return Err(Unanswered::Busy);
        }
        let broker = self.broker(deadline).await?;
        let id = self.next.get() + 1;
        self.next.set(id);
        let bytes = admin::encode_request(id, request).map_err(|_| Unanswered::Invalid)?;
        let waiting = Waiting::new(self, id);
        if self
            .socket
            .try_send_to(&broker, Message::from(bytes))
            .is_err()
        {
            // It may have restarted; the next request looks for it again.
            self.broker.replace(None);
            return Err(Unanswered::Unreachable);
        }
        waiting.reply(deadline).await
    }

    /// The broker's routing identity, once it is connected.
    async fn broker(&self, deadline: Instant) -> Result<Bytes, Unanswered> {
        loop {
            if let Some(broker) = self.broker.borrow().clone() {
                return Ok(broker);
            }
            let seen = self.socket.connections_generation();
            let connections = self.socket.connections().await;
            let connections = connections.map_err(|_| Unanswered::Unreachable)?;
            let ready = connections.into_iter().find(|c| c.peer_info.is_some());
            if let Some(ready) = ready {
                self.broker.replace(Some(ready.identity));
                continue;
            }
            let changed = tokio::time::timeout_at(deadline, self.socket.connections_changed(seen));
            if !matches!(changed.await, Ok(Ok(_))) {
                return Err(Unanswered::Unreachable);
            }
        }
    }

    /// Keep a reply for the request that waits for it, and wake the
    /// waiting requests. A reply nobody waits for any more is dropped.
    fn deliver(&self, message: &Message) {
        let frame = message.iter().next().unwrap_or_default();
        if let Ok((id, reply)) = admin::decode_reply(&frame)
            && let Some(slot) = self.waiting.borrow_mut().get_mut(&id)
        {
            *slot = Some(reply);
        }
        self.arrived.notify_waiters();
    }

    fn taken(&self, id: u64) -> Option<Reply> {
        self.waiting
            .borrow_mut()
            .get_mut(&id)
            .and_then(Option::take)
    }
}

/// A sent request, until it has its reply or is given up.
struct Waiting<'a> {
    admin: &'a Admin,
    id: u64,
}

impl<'a> Waiting<'a> {
    fn new(admin: &'a Admin, id: u64) -> Self {
        admin.waiting.borrow_mut().insert(id, None);
        Self { admin, id }
    }

    /// The reply, received by this request or by another that had the
    /// turn to receive.
    async fn reply(&self, deadline: Instant) -> Result<Reply, Unanswered> {
        let admin = self.admin;
        loop {
            // Taken before looking, so no wake between the two is lost.
            let arrived = admin.arrived.notified();
            if let Some(reply) = admin.taken(self.id) {
                return Ok(reply);
            }
            tokio::select! {
                _turn = admin.receiving.lock() => {
                    if let Some(reply) = admin.taken(self.id) {
                        return Ok(reply);
                    }
                    let received = admin.socket.recv_from();
                    match tokio::time::timeout_at(deadline, received).await {
                        Ok(Ok((_, message))) => admin.deliver(&message),
                        Ok(Err(_)) => return Err(Unanswered::Unreachable),
                        Err(_) => return Err(Unanswered::TimedOut),
                    }
                }
                () = arrived => {}
                () = tokio::time::sleep_until(deadline) => return Err(Unanswered::TimedOut),
            }
        }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.admin.waiting.borrow_mut().remove(&self.id);
    }
}
