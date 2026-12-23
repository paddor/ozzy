//! A connection worker's way to the consumer groups, which another thread
//! owns. Each group request goes there over an OMQ inproc DEALER as the
//! Kafka request's bytes, and its framed answer comes back the same way.
//! [`Asking::deliver`] hands each answer to the request that waits for it. A
//! request's ID alone tells the owner that nobody waits for it any more.

use crate::api::Refused;
use crate::rights::Rights;
use bytes::Bytes;
use omq_tokio::{Endpoint, Message, Options, Socket, SocketType, TrySendError};
use ozzy::Context;
use ozzy_io::signal::DataSignal;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::{convert::Infallible, time::Duration};
use tokio::sync::oneshot;

/// Answers taken from the socket at once.
const BATCH: usize = 64;

/// The worker's end of the groups owner's socket.
#[derive(Debug)]
pub struct Asking {
    socket: Socket,
    next: Cell<u64>,
    /// Each sent request's ID, and where its answer goes.
    waiting: RefCell<BTreeMap<u64, oneshot::Sender<Bytes>>>,
    /// Requests whose clients are gone, to tell the groups owner, which may
    /// hold them for minutes.
    given_up: RefCell<VecDeque<u64>>,
    /// Marked when a request is given up.
    woken: DataSignal,
}

impl Asking {
    /// Connect to the groups owner at `endpoint`. The socket queues
    /// `outstanding` requests each way, as many as the worker's
    /// connections have unanswered, so neither end finds it full.
    ///
    /// # Errors
    ///
    /// Fails when the endpoint is not one OMQ can connect to.
    pub async fn connect(
        context: &Context,
        endpoint: Endpoint,
        outstanding: usize,
    ) -> Result<Self, omq_tokio::Error> {
        let queued = u32::try_from(outstanding).unwrap_or(u32::MAX);
        let options = Options::default()
            .send_hwm(queued)
            .recv_hwm(queued)
            .linger(Duration::ZERO);
        let socket = context.socket(SocketType::Dealer, options);
        socket.connect(endpoint).await?;
        Ok(Self {
            socket,
            next: Cell::new(0),
            waiting: RefCell::new(BTreeMap::new()),
            given_up: RefCell::default(),
            woken: DataSignal::default(),
        })
    }

    /// Tell the groups owner of the requests given up. Gives whether all
    /// were told: the others wait for room in the socket.
    fn give_up(&self) -> bool {
        self.woken.drain(|| {
            let mut given_up = self.given_up.borrow_mut();
            while let Some(id) = given_up.front() {
                let told = Message::from(Bytes::copy_from_slice(&id.to_be_bytes()));
                if let Err(TrySendError::Full(_)) = self.socket.try_send(told) {
                    return false;
                }
                given_up.pop_front();
            }
            true
        })
    }

    /// Send `request`, from the client at `peer` with `rights`, and wait for
    /// its framed answer. The owner looks the user's rights up itself. A
    /// request the groups owner refuses closes the connection. Cancel safe:
    /// the owner drops the request of a dropped call.
    pub async fn ask(
        &self,
        peer: &str,
        rights: &Rights,
        request: Vec<u8>,
    ) -> Result<Vec<u8>, Refused> {
        let id = self.next.get() + 1;
        self.next.set(id);
        let (sender, answered) = oneshot::channel();
        let _waiting = Waiting::new(self, id, sender);
        let parts = [
            Bytes::copy_from_slice(&id.to_be_bytes()),
            Bytes::copy_from_slice(peer.as_bytes()),
            Bytes::copy_from_slice(rights.user().as_bytes()),
            Bytes::from(request),
        ];
        let mut message = Message::multipart(parts);
        loop {
            // First the requests given up: the owner never holds more than
            // the connections can have unanswered.
            if self.give_up() {
                match self.socket.try_send(message) {
                    Ok(()) => break,
                    Err(TrySendError::Full(returned)) => message = returned,
                    Err(_) => return Err(Refused::Close),
                }
            }
            self.socket.wait_send_ready().await;
        }
        let answer = answered.await.map_err(|_| Refused::Close)?;
        if answer.is_empty() {
            return Err(Refused::Close);
        }
        Ok(Vec::from(answer))
    }

    /// Hand each answer to the request that waits for it, and tell the
    /// groups owner of requests given up, until the future is dropped. An
    /// answer nobody waits for any more is dropped.
    pub async fn deliver(&self) -> Infallible {
        let mut received = Vec::with_capacity(BATCH);
        loop {
            let told = self.give_up();
            tokio::select! {
                taken = self.socket.recv_many_into(BATCH, &mut received) => {
                    if taken.is_err() {
                        // Closed: the gateway stops.
                        std::future::pending::<()>().await;
                    }
                }
                () = self.woken.ready() => {}
                () = self.socket.wait_send_ready(), if !told => {}
            }
            for message in received.drain(..) {
                let Ok([id, answer]) = message.try_as_parts::<2>() else {
                    continue;
                };
                let Ok(id) = <[u8; 8]>::try_from(&id[..]) else {
                    continue;
                };
                let waiting = self.waiting.borrow_mut().remove(&u64::from_be_bytes(id));
                if let Some(waiting) = waiting {
                    let _ = waiting.send(answer);
                }
            }
        }
    }
}

/// A sent request, until it has its answer or is given up.
struct Waiting<'a> {
    asking: &'a Asking,
    id: u64,
}

impl<'a> Waiting<'a> {
    fn new(asking: &'a Asking, id: u64, sender: oneshot::Sender<Bytes>) -> Self {
        asking.waiting.borrow_mut().insert(id, sender);
        Self { asking, id }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        // Without an entry it has its answer.
        if (self.asking.waiting.borrow_mut().remove(&self.id)).is_some() {
            self.asking.given_up.borrow_mut().push_back(self.id);
            self.asking.woken.mark();
        }
    }
}
