//! The TCP listener for Kafka clients.
//!
//! One future serves every connection of a listener, so a gateway worker
//! owns its connections without a lock. A connection works on several
//! requests at once and answers them in order. It reads the next request
//! once the records of the one before are admitted, so they keep their
//! order, and once a Fetch before it is answered, as a Kafka broker
//! holds back a connection's requests until it answers one. With
//! [`Limits::pipelined`] requests unanswered it reads no more, so a
//! producer that outruns the brokers is held back by TCP. Answers that
//! are ready together go out in one write. Group requests go to the
//! thread that owns the consumer groups.

use crate::cluster::Cluster;
use crate::cursors::Bounds;
use crate::groups::asking::Asking;
use crate::rights::Rights;
use answers::Answers;
use futures::{StreamExt, stream::FuturesUnordered};
use leaving::Connection;
use requests::Requests;
use serving::{Admission, Client, Serving, Shared, respond};
use signin::{Door, Places, Signing};
use std::{cell::Cell, convert::Infallible, io, pin::pin, rc::Rc, task::Poll, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Semaphore, SemaphorePermit, mpsc},
    time::Instant,
};

/// Bounds of one listener.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Connections served at once. Further clients wait in the listen
    /// queue.
    pub connections: usize,
    /// Largest request, without its size prefix. A larger one closes the
    /// connection before anything is allocated for it.
    pub request_bytes: usize,
    /// Request and answer bytes all connections hold at once. A request
    /// that does not fit waits in its connection's input buffer, which
    /// holds up to 64 KiB of read-ahead, or unread, so TCP holds its
    /// client back.
    pub buffered_bytes: usize,
    /// Requests one connection works on at once.
    pub pipelined: usize,
    /// Topics one Metadata request may name.
    pub request_topics: usize,
    /// Partitions one Produce, Fetch, or `ListOffsets` request may name.
    pub request_partitions: usize,
    /// Bounds of each connection's Fetch requests. Their answers' bytes
    /// count against [`Self::buffered_bytes`] until they are written.
    pub fetch: Bounds,
    /// Clients that sign in at once, where users do. They are some of
    /// [`Self::connections`].
    pub signing: Signing,
    /// How long a new client may take to sign in.
    pub sign_in: Duration,
    /// How long a connection may go without completing a request.
    pub idle: Duration,
    /// How long writing one answer may take. A client that stops reading
    /// is closed, which frees the bytes its answers hold.
    pub write: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            connections: 1024,
            request_bytes: 4 * 1024 * 1024,
            buffered_bytes: 64 * 1024 * 1024,
            pipelined: 8,
            request_topics: 1024,
            request_partitions: 1024,
            fetch: Bounds {
                readers: 1024,
                idle: Duration::from_secs(60),
                wait: Duration::from_secs(30),
                bytes: 8 * 1024 * 1024,
            },
            signing: Signing {
                clients: 512,
                per_address: 128,
            },
            sign_in: Duration::from_secs(15),
            idle: Duration::from_secs(600),
            write: Duration::from_secs(30),
        }
    }
}

/// Where a worker's connections come from.
#[derive(Debug)]
pub enum Incoming {
    /// Accepted from this listener.
    Listener(TcpListener),
    /// Accepted by another thread, which hands each over: see [`accept`].
    Handed(mpsc::Receiver<std::net::TcpStream>),
}

impl Incoming {
    /// The next connection. Cancel safe.
    async fn next(&mut self) -> io::Result<TcpStream> {
        match self {
            Self::Listener(listener) => accepted(listener).await,
            Self::Handed(handed) => loop {
                // Without an acceptor no more come.
                let Some(stream) = handed.recv().await else {
                    return std::future::pending().await;
                };
                // One that cannot join this worker's runtime is closed.
                if let Ok(stream) = TcpStream::from_std(stream) {
                    return Ok(stream);
                }
            },
        }
    }
}

/// The next connection `listener` accepts.
///
/// # Errors
///
/// Fails when the listener can accept no more connections for a reason
/// that waiting does not cure.
async fn accepted(listener: &TcpListener) -> io::Result<TcpStream> {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => return Ok(stream),
            Err(failure) if transient(&failure) => {
                // Out of descriptors or memory: closing connections frees
                // them. Do not spin meanwhile.
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(failure) => return Err(failure),
        }
    }
}

/// How long a client waits for a worker before the gateway says it is full.
const FULL_AFTER: Duration = Duration::from_secs(1);
/// How long the gateway waits before it says again that it is full.
const FULL_AGAIN: Duration = Duration::from_secs(60);

/// Accept connections on `listener` and hand each to a worker, in turn.
/// One whose worker takes no more goes to the next that does; while none
/// does, the listen queue holds them.
///
/// # Errors
///
/// As [`serve`], or when a worker is gone.
pub async fn accept(
    listener: &TcpListener,
    workers: &[mpsc::Sender<std::net::TcpStream>],
) -> io::Result<Infallible> {
    let gone = || io::Error::other("a gateway worker stopped");
    let mut next = 0;
    let mut said: Option<Instant> = None;
    loop {
        let mut stream = Some(accepted(listener).await?.into_std()?);
        let count = workers.len();
        for turn in 0..count {
            let Some(given) = stream.take() else {
                break;
            };
            match workers[(next + turn) % count].try_send(given) {
                Ok(()) => next = (next + turn + 1) % count,
                Err(mpsc::error::TrySendError::Full(returned)) => stream = Some(returned),
                Err(mpsc::error::TrySendError::Closed(_)) => return Err(gone()),
            }
        }
        if let Some(stream) = stream {
            let room = workers.iter().map(|worker| Box::pin(worker.reserve()));
            let mut room = futures::future::select_all(room);
            // A worker with a place free takes the one before within moments.
            let waited = tokio::time::timeout(FULL_AFTER, &mut room).await;
            if waited.is_err() && said.is_none_or(|at| at.elapsed() >= FULL_AGAIN) {
                said = Some(Instant::now());
                eprintln!(
                    "ozzy-kafka: every worker has all the connections it takes; more clients \
                     wait until one closes. More `--workers` take more"
                );
            }
            let (room, index, _) = match waited {
                Ok(found) => found,
                Err(_) => room.await,
            };
            room.map_err(|_| gone())?.send(stream);
            next = (index + 1) % count;
        }
    }
}

/// Serve the Kafka clients that `incoming` gives and `door` lets in until the
/// future is dropped, and send their group requests to `groups`. Dropping it closes every
/// connection.
///
/// # Errors
///
/// As [`accept`].
pub async fn serve(
    mut incoming: Incoming,
    cluster: &Cluster,
    groups: Option<&Asking>,
    door: &Door,
    limits: Limits,
) -> io::Result<Infallible> {
    let buffered = Semaphore::new(limits.buffered_bytes.max(limits.request_bytes));
    let (buffered, turn, places) = (&buffered, &Turn::default(), &Places::default());
    let mut connections = FuturesUnordered::new();
    let mut delivering = pin!(async {
        match groups {
            Some(groups) => groups.deliver().await,
            None => std::future::pending().await,
        }
    });
    // Each connection is polled once a turn and takes a bounded share of
    // it: see `Turn`.
    tokio::task::unconstrained(async {
        loop {
            // Answers handed over go to their connections in the same turn.
            tokio::select! {
                biased;
                never = &mut delivering => match never {},
                Some(()) = connections.next(), if !connections.is_empty() => {}
                stream = incoming.next(), if connections.len() < limits.connections => {
                    let shared = Shared {
                        cluster, groups, door, places, limits, buffered, turn,
                    };
                    connections.push(turn.serve(connection(stream?, shared)));
                }
            }
        }
    })
    .await
}

/// Steps a connection takes in one turn of its worker, each a request read
/// or answers written. A client that keeps its connection busy lets the
/// others go after so many.
const STEPS: u32 = 64;

/// The steps left to the connection being polled. A worker's connections
/// are polled in turn, each at most once a turn, and none goes on past its
/// steps. The runtime's budget is not used: all connections would share
/// it, and the one it ran out on would lose its place to every other, so
/// some connections would fall far behind the rest.
#[derive(Debug, Default)]
struct Turn(Cell<u32>);

impl Turn {
    /// Poll `connection` with a new share of steps each time.
    fn serve<F: Future<Output = ()>>(&self, connection: F) -> impl Future<Output = ()> {
        let mut connection = Box::pin(connection);
        std::future::poll_fn(move |cx| {
            self.0.set(STEPS);
            connection.as_mut().poll(cx)
        })
    }

    /// Take a step, first waiting for the next turn if this one's are
    /// taken.
    async fn step(&self) {
        if self.0.get() == 0 {
            tokio::task::yield_now().await;
        }
        self.0.set(self.0.get().saturating_sub(1));
    }
}

/// Whether a failed accept says nothing about the listener itself.
fn transient(failure: &io::Error) -> bool {
    !matches!(
        failure.kind(),
        io::ErrorKind::InvalidInput | io::ErrorKind::NotConnected | io::ErrorKind::Unsupported
    )
}

/// Let the client of `stream` in, then serve it as [`served`] does, for as
/// long as it has the rights it came in with.
async fn connection(stream: TcpStream, shared: Shared<'_>) {
    let (limits, buffered) = (shared.limits, shared.buffered);
    // Answers are whole messages; nothing gains from delaying them.
    let _ = stream.set_nodelay(true);
    // Kafka names a member's host as `/address`.
    let peer = stream
        .peer_addr()
        .map_or_else(|_| String::new(), |peer| format!("/{}", peer.ip()));
    let Door::Users(door) = shared.door else {
        let rights = Rights::Trusted;
        let requests = Requests::new(limits.request_bytes, buffered);
        return served(stream, requests, &Client { peer, rights }, shared).await;
    };
    let Some(place) = shared.places.take(&peer, limits.signing) else {
        return;
    };
    let entering = door.enter(stream, &peer, buffered, shared.offered());
    let entered = tokio::time::timeout(limits.sign_in, entering).await;
    drop(place);
    let Ok(Some((stream, mut requests, user))) = entered else {
        return;
    };
    requests.allow(limits.request_bytes);
    let rights = Rights::User(user.clone());
    let client = Client { peer, rights };
    tokio::select! {
        // A user that changed gets nothing more, not even what it sent.
        biased;
        () = door.changed(user) => {}
        () = served(stream, requests, &client, shared) => {}
    }
}

/// Serve one client until it leaves, idles, or sends what the gateway
/// cannot answer. Answers before a request that closes the connection
/// are still sent.
async fn served(
    mut stream: impl Connection,
    mut requests: Requests<'_>,
    client: &Client,
    shared: Shared<'_>,
) {
    let (limits, turn) = (shared.limits, shared.turn);
    let (cursors, sequences) = (Cell::new(None), Rc::default());
    let serving = Serving {
        shared,
        client,
        cursors: &cursors,
        sequences: &sequences,
    };
    // Until the last request's records are admitted, or the last Fetch is
    // answered, none is read.
    let admitting = Cell::new(false);
    let mut answers = Answers::new();
    let idle = tokio::time::sleep(limits.idle);
    tokio::pin!(idle);
    loop {
        turn.step().await;
        let reading = !admitting.get() && answers.len() < limits.pipelined;
        // The answers go first: only they admit a request.
        tokio::select! {
            biased;
            Some(closing) = answers.next() => {
                // A request that closes the connection ends it after the
                // answers before it.
                let written = tokio::time::timeout(limits.write, answers.write(&mut stream));
                if !matches!(written.await, Ok(Ok(()))) || closing {
                    return;
                }
                idle.as_mut().reset(Instant::now() + limits.idle);
            }
            () = admitted(&admitting), if admitting.get() => {}
            received = next(&mut requests, &mut stream, reading) => {
                let Some((request, held)) = received else {
                    return;
                };
                idle.as_mut().reset(Instant::now() + limits.idle);
                answers.push(respond(request, held, serving, Admission::new(&admitting)));
            }
            () = &mut idle, if answers.is_empty() => return,
        }
    }
}

/// The client's next request while `reading`, or `None` once it left.
async fn next<'c>(
    requests: &mut Requests<'c>,
    stream: &mut impl Connection,
    reading: bool,
) -> Option<(Vec<u8>, SemaphorePermit<'c>)> {
    if reading {
        return requests.next(stream).await.ok();
    }
    stream.left().await;
    None
}

/// Ready once the last request read is admitted. It needs no waker:
/// only polling the connection's answers admits a request, and the
/// connection polls them just before.
async fn admitted(admitting: &Cell<bool>) {
    std::future::poll_fn(|_| {
        if admitting.get() {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
}

mod answers;
mod leaving;
mod requests;
mod serving;
pub mod signin;
#[cfg(test)]
mod tests;
