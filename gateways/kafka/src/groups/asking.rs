//! A connection worker's way to the consumer groups, which another thread
//! owns. Each group request goes there over an OMQ inproc DEALER as the
//! Kafka request's bytes, and its framed answer comes back the same way.
//! [`Asking::deliver`] hands each answer to the request that waits for it.

use crate::api::Refused;
use crate::rights::Rights;
use bytes::Bytes;
use omq_tokio::{Endpoint, Message, Options, Socket, SocketType, TrySendError};
use ozzy::Context;
use std::cell::{Cell, RefCell};
use std::{collections::BTreeMap, convert::Infallible, time::Duration};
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
        })
    }

    /// Send `request`, from the client at `peer` with `rights`, and wait for
    /// its framed answer. The owner looks the user's rights up itself. A request the groups owner refuses closes the connection.
    /// Cancel safe: a dropped call leaves nothing behind.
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
            match self.socket.try_send(message) {
                Ok(()) => break,
                Err(TrySendError::Full(returned)) => message = returned,
                Err(_) => return Err(Refused::Close),
            }
            self.socket.wait_send_ready().await;
        }
        let answer = answered.await.map_err(|_| Refused::Close)?;
        if answer.is_empty() {
            return Err(Refused::Close);
        }
        Ok(Vec::from(answer))
    }

    /// Hand each answer to the request that waits for it, until the future
    /// is dropped. An answer nobody waits for any more is dropped.
    pub async fn deliver(&self) -> Infallible {
        let mut received = Vec::with_capacity(BATCH);
        loop {
            if self
                .socket
                .recv_many_into(BATCH, &mut received)
                .await
                .is_err()
            {
                // Closed: the gateway stops.
                std::future::pending::<()>().await;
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
        self.asking.waiting.borrow_mut().remove(&self.id);
    }
}
